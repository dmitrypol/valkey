/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "cluster_shardcompare.h"
#include "cluster_legacy.h"
#include <valkey/valkey.h>

/* To follow a CLUSTER SHARDCOMPARE request, start at clusterShardCompareCommand()
 * at the end of this file. It starts the remote lookup or connection and blocks
 * only the requesting client.
 *
 * The remote I/O callbacks invoke finishShardComparison() with a reply or an
 * error. On success it builds both slot maps, calls compareShardSlotMaps() to
 * plan local migrations, and sends the plan through replyWithShardComparison().
 * The command never applies the migrations. */

/* --- Request state and phases ------------------------------------------ */

typedef enum {
    SHARD_COMPARE_CONNECT,
    SHARD_COMPARE_AUTH,
    SHARD_COMPARE_FETCH_SHARDS
} shardComparePhase;

static const char *const phase_labels[] = {
    [SHARD_COMPARE_CONNECT] = "connection",
    [SHARD_COMPARE_AUTH] = "authentication",
    [SHARD_COMPARE_FETCH_SHARDS] = "CLUSTER SHARDS",
};

/* The lookup points to the request so it can deliver the resolved address.
 * The request points back so it can clear that link on timeout or disconnect,
 * letting the lookup finish without touching a freed request. */
typedef struct remoteHostLookup {
    shardCompareRequest *request; /* Only dereferenced on the main thread. */
    sds host;
    char ip[NET_IP_STR_LEN];
} remoteHostLookup;

struct shardCompareRequest {
    client *client;
    connection *remote_conn;
    remoteHostLookup *lookup;
    int port;
    shardComparePhase phase;
    mstime_t deadline;
    mstime_t (*clock_ms)(void);
    shardCompareCallback *on_complete;
    sds remote_command;
    size_t remote_command_bytes_sent;
    valkeyReader *reader;                                  /* Decodes the remote reply across partial reads. */
    valkeyReplyObjectFunctions functions;                  /* Per-request copy of the callbacks that create and free reply objects. */
    void *(*create_array)(const valkeyReadTask *, size_t); /* Original array builder called after checking nesting and element limits. */
    size_t array_elements;
    size_t remote_bytes_received;
};

/* --- Slot maps and validation ------------------------------------------ */

shardSlotMap *createShardSlotMap(int shard_count) {
    shardSlotMap *map = zcalloc(sizeof(*map));
    map->shard_count = shard_count;
    map->shards = zcalloc(sizeof(shardMapEntry) * shard_count);
    map->ordered = zmalloc(sizeof(shardMapEntry *) * shard_count);
    for (int i = 0; i < shard_count; i++) map->ordered[i] = &map->shards[i];
    return map;
}

void freeShardSlotMap(shardSlotMap *map) {
    zfree(map->ordered);
    zfree(map->shards);
    zfree(map);
}

const char *assignSlotRangeToShard(shardSlotMap *map, int shard_index, long long start, long long end) {
    if (start < 0 || start > end || end >= CLUSTER_SLOTS) return "invalid slot range";
    for (int slot = start; slot <= end; slot++) {
        if (map->owner[slot]) return "overlapping slot ranges";
        map->owner[slot] = &map->shards[shard_index];
    }
    return NULL;
}

static int compareShardIds(const shardMapEntry *left_shard, const shardMapEntry *right_shard) {
    return memcmp(left_shard->id, right_shard->id, CLUSTER_NAMELEN);
}

static int compareShardsById(const void *left, const void *right) {
    return compareShardIds(*(shardMapEntry *const *)left, *(shardMapEntry *const *)right);
}

static sds validateAndSortShardMap(shardSlotMap *map, const char *cluster_label) {
    qsort(map->ordered, map->shard_count, sizeof(shardMapEntry *), compareShardsById);
    for (int i = 0; i < map->shard_count; i++) {
        shardMapEntry *shard = map->ordered[i];
        if (i && !compareShardIds(shard, map->ordered[i - 1]))
            return sdscatprintf(sdsempty(), "Invalid %s slot map: duplicate shard ID", cluster_label);
        shard->partner = NULL;
        shard->slot_count = 0;
    }
    for (int slot = 0; slot < CLUSTER_SLOTS; slot++) {
        if (!map->owner[slot]) return sdscatprintf(sdsempty(), "Incomplete %s slot map: slot %d has no owner", cluster_label, slot);
        map->owner[slot]->slot_count++;
    }
    return NULL;
}

/* --- Shard pairing and migration planning ------------------------------ */

typedef struct shardPairOverlap {
    shardMapEntry *local, *remote;
    int overlap_slot_count;
} shardPairOverlap;

/* qsort passes the addresses of array elements as const void * arguments.
 * Both shard-pair comparators read these elements as shardPairOverlap records. */
static int compareShardPairsByIds(const void *left, const void *right) {
    const shardPairOverlap *left_pair = left;
    const shardPairOverlap *right_pair = right;
    int diff = compareShardIds(left_pair->local, right_pair->local);
    return diff ? diff : compareShardIds(left_pair->remote, right_pair->remote);
}

static int compareShardPairsByOverlapDesc(const void *left, const void *right) {
    const shardPairOverlap *left_pair = left;
    const shardPairOverlap *right_pair = right;
    int diff = right_pair->overlap_slot_count - left_pair->overlap_slot_count;
    return diff ? diff : compareShardPairsByIds(left, right);
}

static int compareMigrationsBySourceTargetStart(const void *left, const void *right) {
    const slotMigrationRange *left_range = left;
    const slotMigrationRange *right_range = right;
    int diff = compareShardIds(left_range->source, right_range->source);
    if (!diff) diff = compareShardIds(left_range->target, right_range->target);
    return diff ? diff : left_range->start - right_range->start;
}

static void pairShards(shardMapEntry *local, shardMapEntry *remote) {
    local->partner = remote;
    remote->partner = local;
}

/* Walk both ID orders once for identical empty sets, then again for the
 * remaining zero-overlap pairs after greedy matching. */
static void pairRemainingShardsById(shardSlotMap *local, shardSlotMap *remote, bool empty_only) {
    int j = 0;
    for (int i = 0; i < local->shard_count; i++) {
        shardMapEntry *local_shard = local->ordered[i];
        if (local_shard->partner || (empty_only && local_shard->slot_count)) continue;
        while (j < remote->shard_count) {
            shardMapEntry *remote_shard = remote->ordered[j++];
            if (remote_shard->partner || (empty_only && remote_shard->slot_count)) continue;
            pairShards(local_shard, remote_shard);
            break;
        }
    }
}

/* Migration ranges are disjoint and include both endpoints. */
int countMismatchedSlots(const slotMigrationPlan *plan) {
    int count = 0;
    for (int i = 0; i < plan->range_count; i++) {
        const slotMigrationRange *range = &plan->slot_ranges[i];
        count += range->end - range->start + 1;
    }
    return count;
}

/* On success the maps hold the pairing and the caller owns plan->slot_ranges.
 * Validate both sides even when unequal counts preclude a plan. */
sds compareShardSlotMaps(shardSlotMap *local, shardSlotMap *remote, slotMigrationPlan *plan) {
    *plan = (slotMigrationPlan){0};
    sds err = validateAndSortShardMap(local, "local");
    if (!err) err = validateAndSortShardMap(remote, "remote");
    if (err || local->shard_count != remote->shard_count) return err;

    pairRemainingShardsById(local, remote, true);

    /* Each consecutive range with the same two owners contributes one overlap.
     * This avoids comparing every local shard with every remote shard. */
    shardPairOverlap *overlaps = zmalloc(CLUSTER_SLOTS * sizeof(*overlaps));
    int overlap_range_count = 0;
    for (int i = 0; i < CLUSTER_SLOTS; i++) {
        shardMapEntry *local_shard = local->owner[i], *remote_shard = remote->owner[i];
        if (overlap_range_count && overlaps[overlap_range_count - 1].local == local_shard && overlaps[overlap_range_count - 1].remote == remote_shard)
            overlaps[overlap_range_count - 1].overlap_slot_count++;
        else
            overlaps[overlap_range_count++] = (shardPairOverlap){local_shard, remote_shard, 1};
    }

    /* A pair can share several disjoint ranges. Group them by shard IDs
     * and sum their slot counts before ranking the pairs. */
    qsort(overlaps, overlap_range_count, sizeof(*overlaps), compareShardPairsByIds);
    int distinct_pair_count = 0;
    for (int i = 0; i < overlap_range_count; i++) {
        shardPairOverlap overlap = overlaps[i];
        if (distinct_pair_count && overlaps[distinct_pair_count - 1].local == overlap.local && overlaps[distinct_pair_count - 1].remote == overlap.remote)
            overlaps[distinct_pair_count - 1].overlap_slot_count += overlap.overlap_slot_count;
        else
            overlaps[distinct_pair_count++] = overlap;
    }

    /* Pair identical slot sets first, then take the largest remaining
     * overlaps. Shard IDs break ties and pair any shards left over. */
    for (int i = 0; i < distinct_pair_count; i++) {
        shardPairOverlap *overlap = &overlaps[i];
        if (overlap->overlap_slot_count == overlap->local->slot_count && overlap->overlap_slot_count == overlap->remote->slot_count) pairShards(overlap->local, overlap->remote);
    }
    qsort(overlaps, distinct_pair_count, sizeof(*overlaps), compareShardPairsByOverlapDesc);
    for (int i = 0; i < distinct_pair_count; i++) {
        shardPairOverlap *overlap = &overlaps[i];
        if (!overlap->local->partner && !overlap->remote->partner) pairShards(overlap->local, overlap->remote);
    }
    zfree(overlaps);
    pairRemainingShardsById(local, remote, false);

    /* The remote owner identifies the desired local owner through its partner.
     * Merge adjacent slots only if they have the same source and target shards. */
    slotMigrationRange *last = NULL;
    for (int i = 0; i < CLUSTER_SLOTS; i++) {
        shardMapEntry *source = local->owner[i], *target = remote->owner[i]->partner;
        if (source == target) continue;
        if (last && last->end + 1 == i && last->source == source && last->target == target)
            last->end = i;
        else {
            if (!last) plan->slot_ranges = zmalloc(CLUSTER_SLOTS * sizeof(*last));
            last = &plan->slot_ranges[plan->range_count++];
            *last = (slotMigrationRange){source, target, i, i};
        }
    }
    if (plan->range_count) qsort(plan->slot_ranges, plan->range_count, sizeof(*last), compareMigrationsBySourceTargetStart);
    return NULL;
}

/* --- Command options and slot map construction ------------------------- */

static bool matchesOption(sds arg, const char *name) {
    return sdslen(arg) == strlen(name) && !strcasecmp(arg, name);
}

/* argv starts at the host. Credentials are borrowed until AUTH is encoded. */
const char *parseShardCompareOptions(robj **argv, int argc, mstime_t now, shardCompareOptions *opts) {
    long long port, timeout = SHARD_COMPARE_DEFAULT_TIMEOUT;
    bool seen_timeout = false;
    *opts = (shardCompareOptions){0};
    if (argc < 2) return "syntax error";
    opts->host = objectGetVal(argv[0]);
    if (!sdslen(opts->host) || strlen(opts->host) != sdslen(opts->host)) return "Invalid remote host";
    if (getLongLongFromObject(argv[1], &port) != C_OK || port < 1 || port > 65535) return "Invalid remote port";
    opts->port = port;
    for (int i = 2; i < argc;) {
        sds arg = objectGetVal(argv[i++]);
        if (matchesOption(arg, "auth") && !opts->user && argc - i >= 2) {
            opts->user = objectGetVal(argv[i++]);
            opts->password = objectGetVal(argv[i++]);
        } else if (matchesOption(arg, "timeout") && !seen_timeout && i < argc) {
            seen_timeout = true;
            if (getLongLongFromObject(argv[i++], &timeout) != C_OK || timeout <= 0) return "Invalid TIMEOUT";
        } else
            return "syntax error";
    }
    if (timeout > LLONG_MAX - now) return "Invalid TIMEOUT";
    opts->deadline = now + timeout;
    return NULL;
}

static bool matchesReplyField(valkeyReply *key, const char *name) {
    return key->len == strlen(name) && !memcmp(key->str, name, key->len);
}

/* The outbound connection speaks RESP2, so shard maps are alternating
 * field/value arrays. Node metadata does not determine slot ownership. */
static const char *parseShardEntry(valkeyReply *entry, shardSlotMap *map, int shard_index) {
    valkeyReply *id = NULL, *slots = NULL, *nodes = NULL;
    if (entry->type != VALKEY_REPLY_ARRAY || entry->elements % 2) return "expected shard map";
    for (size_t i = 0; i < entry->elements; i += 2) {
        valkeyReply *key = entry->element[i], *value = entry->element[i + 1];
        if (key->type != VALKEY_REPLY_STRING) return "invalid shard field";
        if (matchesReplyField(key, "id")) {
            if (id) return "duplicate id field";
            id = value;
        } else if (matchesReplyField(key, "slots")) {
            if (slots) return "duplicate slots field";
            slots = value;
        } else if (matchesReplyField(key, "nodes")) {
            if (nodes) return "duplicate nodes field";
            nodes = value;
        }
    }
    if (!id || id->type != VALKEY_REPLY_STRING || id->len != CLUSTER_NAMELEN ||
        strspn(id->str, "0123456789abcdef") != CLUSTER_NAMELEN) return "invalid shard ID";
    shardMapEntry *shard = &map->shards[shard_index];
    memcpy(shard->id, id->str, CLUSTER_NAMELEN);
    if (!nodes || nodes->type != VALKEY_REPLY_ARRAY || !nodes->elements) return "invalid nodes array";
    for (size_t i = 0; i < nodes->elements; i++) {
        valkeyReply *node = nodes->element[i];
        if (node->type != VALKEY_REPLY_ARRAY || node->elements % 2) return "invalid node map";
        bool primary = false;
        const char *ip = "";
        int port = 0, tls_port = 0;
        for (size_t j = 0; j < node->elements; j += 2) {
            valkeyReply *key = node->element[j], *value = node->element[j + 1];
            if (key->type != VALKEY_REPLY_STRING) return "invalid node field";
            if (matchesReplyField(key, "role") && value->type == VALKEY_REPLY_STRING)
                primary = matchesReplyField(value, "master") || matchesReplyField(value, "primary");
            else if (matchesReplyField(key, "ip") && value->type == VALKEY_REPLY_STRING)
                ip = value->str;
            else if (matchesReplyField(key, "port") && value->type == VALKEY_REPLY_INTEGER)
                port = value->integer;
            else if (matchesReplyField(key, "tls-port") && value->type == VALKEY_REPLY_INTEGER)
                tls_port = value->integer;
        }
        if (primary) {
            valkey_strlcpy(shard->primary_ip, ip, sizeof(shard->primary_ip));
            shard->primary_port = port;
            shard->primary_tls_port = tls_port;
        }
    }
    if (!slots || slots->type != VALKEY_REPLY_ARRAY || slots->elements % 2) return "expected slot range pairs";
    for (size_t i = 0; i < slots->elements; i += 2) {
        valkeyReply *first = slots->element[i], *last = slots->element[i + 1];
        if (first->type != VALKEY_REPLY_INTEGER || last->type != VALKEY_REPLY_INTEGER) return "non-integer slot";
        const char *err = assignSlotRangeToShard(map, shard_index, first->integer, last->integer);
        if (err) return err;
    }
    return NULL;
}

const char *parseClusterShardsReply(valkeyReply *reply, shardSlotMap **result) {
    *result = NULL;
    if (reply->type != VALKEY_REPLY_ARRAY || reply->elements > INT_MAX) return "expected shard array";
    shardSlotMap *map = createShardSlotMap(reply->elements);
    for (int i = 0; i < map->shard_count; i++) {
        const char *err = parseShardEntry(reply->element[i], map, i);
        if (err) {
            freeShardSlotMap(map);
            return err;
        }
    }
    *result = map;
    return NULL;
}

/* Use the same shard dictionary as CLUSTER SHARDS, including empty shards.
 * Look up each run of consecutive slots once. */
static shardSlotMap *buildLocalShardSlotMap(void) {
    dict *shards = server.cluster->shards;
    shardSlotMap *map = createShardSlotMap(dictSize(shards));
    dictIterator *it = dictGetIterator(shards);
    int shard_index = 0;
    for (dictEntry *de = dictNext(it); de; de = dictNext(it))
        memcpy(map->shards[shard_index++].id, dictGetKey(de), CLUSTER_NAMELEN);
    dictReleaseIterator(it);
    qsort(map->ordered, map->shard_count, sizeof(shardMapEntry *), compareShardsById);
    for (int slot = 0; slot < CLUSTER_SLOTS;) {
        clusterNode *node = getNodeBySlot(slot);
        if (!node) break;
        shardMapEntry key, *ptr = &key;
        memcpy(key.id, clusterNodeGetShardId(node), CLUSTER_NAMELEN);
        shardMapEntry **owner = bsearch(&ptr, map->ordered, map->shard_count, sizeof(ptr), compareShardsById);
        if (!owner) break;
        do {
            map->owner[slot++] = *owner;
        } while (slot < CLUSTER_SLOTS && getNodeBySlot(slot) == node);
    }
    return map;
}

/* --- Client reply formatting ------------------------------------------- */

static void replyWithShardId(client *c, const char *field, shardMapEntry *shard) {
    addReplyBulkCString(c, field);
    addReplyBulkCBuffer(c, shard->id, CLUSTER_NAMELEN);
}

static int shardPrimaryPort(const shardMapEntry *shard, bool is_remote_conn_tls) {
    return is_remote_conn_tls ? shard->primary_tls_port : shard->primary_port;
}

static void replyWithShardComparison(client *c, shardSlotMap *local, shardSlotMap *remote, slotMigrationPlan *plan) {
    bool shard_counts_equal = local->shard_count == remote->shard_count;
    addReplyMapLen(c, shard_counts_equal ? 5 : 2);
    addReplyBulkCString(c, "status");
    addReplyBulkCString(c, !shard_counts_equal ? "SHARD_COUNT_MISMATCH" : plan->range_count ? "SLOT_MISMATCH"
                                                                                            : "MATCH");
    addReplyBulkCString(c, "shard_counts");
    addReplyMapLen(c, 2);
    addReplyBulkCString(c, "local");
    addReplyLongLong(c, local->shard_count);
    addReplyBulkCString(c, "remote");
    addReplyLongLong(c, remote->shard_count);
    if (!shard_counts_equal) return;
    bool is_remote_conn_tls = connIsTLS(c->bstate->shard_request->remote_conn);
    addReplyBulkCString(c, "shard_pairs");
    addReplyArrayLen(c, local->shard_count);
    for (int i = 0; i < local->shard_count; i++) {
        shardMapEntry *local_shard = local->ordered[i];
        shardMapEntry *partner = local_shard->partner;
        addReplyMapLen(c, 3);
        replyWithShardId(c, "local_shard_id", local_shard);
        replyWithShardId(c, "remote_shard_id", partner);
        addReplyBulkCString(c, "remote_primary_endpoint");
        addReplyMapLen(c, 2);
        addReplyBulkCString(c, "ip");
        addReplyBulkCString(c, partner->primary_ip);
        addReplyBulkCString(c, "port");
        addReplyLongLong(c, shardPrimaryPort(partner, is_remote_conn_tls));
    }
    addReplyBulkCString(c, "mismatched_slot_count");
    addReplyLongLong(c, countMismatchedSlots(plan));
    addReplyBulkCString(c, "recommended_slot_migrations");
    addReplyArrayLen(c, plan->range_count);
    for (int i = 0; i < plan->range_count; i++) {
        slotMigrationRange *range = &plan->slot_ranges[i];
        addReplyMapLen(c, 4);
        addReplyBulkCString(c, "start_slot");
        addReplyLongLong(c, range->start);
        addReplyBulkCString(c, "end_slot");
        addReplyLongLong(c, range->end);
        replyWithShardId(c, "source_local_shard_id", range->source);
        replyWithShardId(c, "target_local_shard_id", range->target);
    }
}

/* --- Request setup, completion, and cleanup ---------------------------- */

/* Limit both nesting and aggregate allocation from untrusted array headers,
 * including when the peer never sends the declared array contents. */
static void *createShardReplyArray(const valkeyReadTask *task, size_t elements) {
    shardCompareRequest *req = task->privdata;
    if (req->reader->ridx > 8 || elements > 2 * 1024 * 1024 - req->array_elements) return NULL;
    req->array_elements += elements;
    return req->create_array(task, elements);
}

shardCompareRequest *createShardCompareRequest(client *c, connection *conn, const shardCompareOptions *opts, shardCompareCallback *on_complete, mstime_t (*clock_ms)(void)) {
    shardCompareRequest *req = zcalloc(sizeof(*req));
    req->client = c;
    req->remote_conn = conn;
    req->phase = SHARD_COMPARE_CONNECT;
    req->deadline = opts->deadline;
    req->port = opts->port;
    req->clock_ms = clock_ms;
    req->on_complete = on_complete;
    req->reader = valkeyReaderCreate();
    if (!req->reader) {
        zfree(req);
        return NULL;
    }
    req->functions = *req->reader->fn;
    req->create_array = req->functions.createArray;
    req->functions.createArray = createShardReplyArray;
    req->reader->fn = &req->functions;
    req->reader->privdata = req;
    connSetPrivateData(conn, req);
    if (opts->user) {
        req->remote_command = sdsnew("*3\r\n$4\r\nAUTH\r\n");
        req->remote_command = sdscatfmt(req->remote_command, "$%U\r\n%S\r\n$%U\r\n%S\r\n",
                                        (unsigned long long)sdslen(opts->user), opts->user,
                                        (unsigned long long)sdslen(opts->password), opts->password);
    }
    return req;
}

static void freeShardCompareRequest(shardCompareRequest *req) {
    if (req->lookup) req->lookup->request = NULL;
    connSetPrivateData(req->remote_conn, NULL);
    connClose(req->remote_conn);
    valkeyReaderFree(req->reader);
    sdsfree(req->remote_command);
    zfree(req);
}

/* unblockClient() calls this on completion, timeout, or disconnect.
 * Detaching the request also makes late connection callbacks harmless. */
void cleanupShardCompareRequest(client *c) {
    freeShardCompareRequest(c->bstate->shard_request);
    c->bstate->shard_request = NULL;
}

static void reportShardCompareFailure(client *c, const char *reason) {
    shardCompareRequest *req = c->bstate->shard_request;
    addReplyErrorFormat(c, "Remote %s %s", phase_labels[req->phase], reason);
    updateStatsOnUnblock(c, 0, 0, ERROR_COMMAND_FAILED);
}

void handleShardCompareTimeout(client *c) {
    reportShardCompareFailure(c, "timed out");
}

/* Completion can free the request. No handler may use it afterwards. */
static void finishShardComparison(client *c, const char *error, valkeyReply *reply) {
    if (error) {
        reportShardCompareFailure(c, error);
    } else {
        shardSlotMap *remote;
        const char *invalid = parseClusterShardsReply(reply, &remote);
        if (invalid) {
            addReplyErrorFormat(c, "Invalid remote CLUSTER SHARDS reply: %s", invalid);
            updateStatsOnUnblock(c, 0, 0, ERROR_COMMAND_FAILED);
        } else {
            shardSlotMap *local = buildLocalShardSlotMap();
            slotMigrationPlan plan;
            sds err = compareShardSlotMaps(local, remote, &plan);
            if (err)
                addReplyError(c, err);
            else
                replyWithShardComparison(c, local, remote, &plan);
            updateStatsOnUnblock(c, 0, 0, err ? ERROR_COMMAND_FAILED : 0);
            sdsfree(err);
            zfree(plan.slot_ranges);
            freeShardSlotMap(local);
            freeShardSlotMap(remote);
        }
    }
    /* The reply is complete. Only process subsequent pipelined commands. */
    c->flag.pending_command = 0;
    unblockClient(c, 1);
}

static bool checkShardCompareDeadline(shardCompareRequest *req) {
    if (req->clock_ms() < req->deadline) return false;
    req->on_complete(req->client, "timed out", NULL);
    return true;
}

/* --- Remote I/O and hostname resolution -------------------------------- */

/* onShardCompareConnected() starts AUTH if credentials were supplied, or
 * CLUSTER SHARDS otherwise. Once writeRemoteCommand() sends the full command,
 * readRemoteReply() collects the reply. A successful AUTH starts CLUSTER SHARDS. */
static void writeRemoteCommand(connection *conn);

static void sendClusterShardsCommand(shardCompareRequest *req) {
    req->phase = SHARD_COMPARE_FETCH_SHARDS;
    req->remote_command = sdsnew("*2\r\n$7\r\nCLUSTER\r\n$6\r\nSHARDS\r\n");
    req->remote_command_bytes_sent = 0;
    if (connSetWriteHandler(req->remote_conn, writeRemoteCommand) == C_ERR) req->on_complete(req->client, "write failed", NULL);
}

static void readRemoteReply(connection *conn) {
    shardCompareRequest *req = connGetPrivateData(conn);
    if (!req || checkShardCompareDeadline(req)) return;
    char buf[PROTO_IOBUF_LEN];
    int n = connRead(conn, buf, sizeof(buf));
    if (n < 0 && connGetState(conn) == CONN_STATE_CONNECTED) return;
    if (n <= 0) {
        req->on_complete(req->client, "read failed", NULL);
        return;
    }
    req->remote_bytes_received += n;
    valkeyReader *reader = req->reader;
    void *object = NULL;
    if (req->remote_bytes_received > 64 * 1024 * 1024 || valkeyReaderFeed(reader, buf, n) != VALKEY_OK ||
        valkeyReaderGetReply(reader, &object) != VALKEY_OK) {
        req->on_complete(req->client, "invalid reply", NULL);
        return;
    }
    if (!object) return;
    valkeyReply *reply = object;
    connSetReadHandler(conn, NULL);
    if (checkShardCompareDeadline(req)) {
        freeReplyObject(reply);
        return;
    }
    if (reader->pos != reader->len)
        req->on_complete(req->client, "invalid trailing data", NULL);
    else if (reply->type == VALKEY_REPLY_ERROR)
        req->on_complete(req->client, "rejected", NULL);
    else if (req->phase == SHARD_COMPARE_AUTH) {
        if (reply->type == VALKEY_REPLY_STATUS && matchesReplyField(reply, "OK"))
            sendClusterShardsCommand(req);
        else
            req->on_complete(req->client, "invalid reply", NULL);
    } else
        req->on_complete(req->client, NULL, reply);
    freeReplyObject(reply);
}

static void writeRemoteCommand(connection *conn) {
    shardCompareRequest *req = connGetPrivateData(conn);
    if (!req || checkShardCompareDeadline(req)) return;
    int n = connWrite(conn, req->remote_command + req->remote_command_bytes_sent, sdslen(req->remote_command) - req->remote_command_bytes_sent);
    if (n < 0 && connGetState(conn) == CONN_STATE_CONNECTED) return;
    if (n <= 0) {
        req->on_complete(req->client, "write failed", NULL);
        return;
    }
    req->remote_command_bytes_sent += n;
    if (req->remote_command_bytes_sent < sdslen(req->remote_command)) return;
    sdsfree(req->remote_command);
    req->remote_command = NULL;
    connSetWriteHandler(conn, NULL);
    if (connSetReadHandler(conn, readRemoteReply) == C_ERR) req->on_complete(req->client, "read failed", NULL);
}

void onShardCompareConnected(connection *conn) {
    shardCompareRequest *req = connGetPrivateData(conn);
    if (!req || checkShardCompareDeadline(req)) return;
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        req->on_complete(req->client, "failed", NULL);
    } else if (req->remote_command) {
        req->phase = SHARD_COMPARE_AUTH;
        if (connSetWriteHandler(conn, writeRemoteCommand) == C_ERR) req->on_complete(req->client, "write failed", NULL);
    } else
        sendClusterShardsCommand(req);
}

static const char *connectToRemoteNode(shardCompareRequest *req, const char *ip) {
    if (req->clock_ms() >= req->deadline) return "timed out";
    if (!*ip || connConnect(req->remote_conn, ip, req->port, server.bind_source_addr, 0, onShardCompareConnected) == C_ERR)
        return "failed";
    return NULL;
}

/* connConnect resolves names synchronously. Keep DNS off the main thread.
 * The lookup owns its own strings even if the blocked client goes away. */
static void handleRemoteHostLookup(void *lookup_data) {
    remoteHostLookup *lookup = lookup_data;
    if (lookup->request) {
        lookup->request->lookup = NULL;
        const char *error = connectToRemoteNode(lookup->request, lookup->ip);
        if (error) lookup->request->on_complete(lookup->request->client, error, NULL);
    }
    sdsfree(lookup->host);
    zfree(lookup);
}

/* Reuse the module API's thread-safe callback queue so the DNS worker can
 * return the lookup result to the main thread without accessing the request. */
int VM_EventLoopAddOneShot(void (*func)(void *), void *user_data);
static void *resolveRemoteHost(void *lookup_data) {
    remoteHostLookup *lookup = lookup_data;
    if (anetResolve(NULL, lookup->host, lookup->ip, sizeof(lookup->ip), ANET_PREFER_IPV4) == ANET_ERR)
        lookup->ip[0] = '\0';
    VM_EventLoopAddOneShot(handleRemoteHostLookup, lookup);
    return NULL;
}

/* --- CLUSTER SHARDCOMPARE command entry point -------------------------- */
/* The command dispatcher calls this entry point for CLUSTER SHARDCOMPARE. */
void clusterShardCompareCommand(client *c) {
    for (int i = 2; i < c->argc; i++) {
        if (matchesOption(objectGetVal(c->argv[i]), "auth")) {
            if (i + 1 < c->argc) redactClientCommandArgument(c, i + 1);
            if (i + 2 < c->argc) redactClientCommandArgument(c, i + 2);
        }
    }
    if (!server.cluster_enabled) {
        addReplyError(c, "This instance has cluster support disabled");
        return;
    }
    if (c->flag.deny_blocking) {
        addReplyError(c, "CLUSTER SHARDCOMPARE requires a blocking client");
        return;
    }
    shardCompareOptions opts;
    const char *error = parseShardCompareOptions(c->argv + 2, c->argc - 2, mstime(), &opts);
    if (error) {
        addReplyError(c, error);
        return;
    }
    connection *conn = connCreate(connTypeOfReplication());
    shardCompareRequest *req = conn ? createShardCompareRequest(c, conn, &opts, finishShardComparison, mstime) : NULL;
    if (!req) {
        if (conn) connClose(conn);
        addReplyError(c, "Remote connection setup failed");
        return;
    }
    /* Synchronous setup errors must leave the executing client intact.
     * Only block once the event loop will receive a completion. */
    char ip[NET_IP_STR_LEN];
    if (anetResolve(NULL, opts.host, ip, sizeof(ip), ANET_IP_ONLY) == ANET_OK) {
        error = connectToRemoteNode(req, opts.host);
    } else {
        remoteHostLookup *lookup = zcalloc(sizeof(*lookup));
        req->lookup = lookup;
        lookup->request = req;
        lookup->host = sdsdup(opts.host);
        pthread_t thread;
        if (pthread_create(&thread, NULL, resolveRemoteHost, lookup) != 0) {
            req->lookup = NULL;
            sdsfree(lookup->host);
            zfree(lookup);
            error = "failed";
        } else {
            pthread_detach(thread);
        }
    }
    if (error) {
        freeShardCompareRequest(req);
        addReplyErrorFormat(c, "Remote connection %s", error);
        return;
    }
    initClientBlockingState(c);
    c->bstate->shard_request = req;
    c->bstate->timeout = opts.deadline;
    blockClient(c, BLOCKED_SHARDCOMPARE);
}
