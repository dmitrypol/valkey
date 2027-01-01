/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "cluster_cross_repl.h"
#include "cluster_legacy.h"
#include "cluster_migrateslots.h"
#include <arpa/inet.h>
#include <strings.h>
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
shardSlotMap *buildLocalShardSlotMap(void) {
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

/* --- CCR attachment and replication stream ----------------------------- */

shardReplicationResult clusterShardReplicatePrepare(const_sds ip,
                                                    const_sds port,
                                                    const shardReplicationLocal *local,
                                                    const shardReplicationUpstream *upstream,
                                                    shardReplicationAttachment *attachment) {
    if (!local->primary) return SHARD_REPL_NOT_PRIMARY;

    if (sdslen(ip) == 2 && sdslen(port) == 3 && !strcasecmp(ip, "no") && !strcasecmp(port, "one")) {
        if (local->role != SHARD_ROLE_DOWNSTREAM) return SHARD_REPL_NOT_DOWNSTREAM;
        if (!attachment->port) return SHARD_REPL_UNCHANGED;
        *attachment = (shardReplicationAttachment){0};
        return SHARD_REPL_DETACH;
    }

    /* Normalize equivalent IPv6 spellings before comparing endpoints. */
    shardReplicationAttachment next = {0};
    struct in6_addr addr;
    int family = strchr(ip, ':') ? AF_INET6 : AF_INET;
    if (sdslen(ip) != strlen(ip) || inet_pton(family, ip, &addr) != 1 ||
        !inet_ntop(family, &addr, next.ip, sizeof(next.ip)))
        return SHARD_REPL_INVALID_IP;

    long long value;
    if (!string2ll(port, sdslen(port), &value) || value < 1 || value > UINT16_MAX)
        return SHARD_REPL_INVALID_PORT;
    next.port = (int)value;

    if (local->role != SHARD_ROLE_DOWNSTREAM) return SHARD_REPL_NOT_DOWNSTREAM;
    for (size_t i = 0; i < local->replica_count; i++) {
        if (!local->replica_roles || local->replica_roles[i] == SHARD_ROLE_UNKNOWN) return SHARD_REPL_REPLICA_UNVERIFIED;
        if (local->replica_roles[i] != SHARD_ROLE_DOWNSTREAM) return SHARD_REPL_NOT_DOWNSTREAM;
    }

    /* Even a retry against the configured endpoint must revalidate its identity. */
    if (!upstream) return SHARD_REPL_NEED_UPSTREAM;
    if (upstream->role == SHARD_ROLE_UNKNOWN) return SHARD_REPL_UPSTREAM_UNVERIFIED;
    if (upstream->role != SHARD_ROLE_UPSTREAM) return SHARD_REPL_NOT_UPSTREAM;
    if (!upstream->shard_id || sdslen(upstream->shard_id) != CLUSTER_NAMELEN ||
        verifyClusterNodeId(upstream->shard_id, CLUSTER_NAMELEN) != C_OK)
        return SHARD_REPL_INVALID_SHARD_ID;
    if (!upstream->primary) return SHARD_REPL_UPSTREAM_REPLICA;
    if (!upstream->paired_shard_id) return SHARD_REPL_NO_MATCH;
    if (sdslen(upstream->paired_shard_id) != CLUSTER_NAMELEN ||
        memcmp(upstream->shard_id, upstream->paired_shard_id, CLUSTER_NAMELEN))
        return SHARD_REPL_WRONG_SHARD;
    if (upstream->claimed_by_other_shard) return SHARD_REPL_CONFLICT;

    memcpy(next.shard_id, upstream->shard_id, CLUSTER_NAMELEN);
    if (attachment->port == next.port && !strcmp(attachment->ip, next.ip) &&
        !memcmp(attachment->shard_id, next.shard_id, CLUSTER_NAMELEN))
        return SHARD_REPL_UNCHANGED;

    *attachment = next;
    return SHARD_REPL_ATTACH;
}

/* A single node can receive only one upstream stream. Keep a new validation
 * separate from the active control link until all checks have succeeded. */
typedef enum {
    SHARD_CONNECT,
    SHARD_AUTH,
    SHARD_INFO,
    SHARD_ROLE,
    SHARD_COMPARE,
    SHARD_DISCOVER,
    SHARD_TOPOLOGY,
    SHARD_IDLE
} shardPhase;

typedef struct shardControl {
    connection *conn;
    client *caller; /* NULL for periodic refreshes. */
    shardPhase phase;
    mstime_t deadline;
    sds request;
    size_t sent;
    size_t received;
    valkeyReader *reader;
    valkeyReplyObjectFunctions functions;
    void *(*create_array)(const valkeyReadTask *, size_t);
    size_t elements;
    sds shard_id;
    sds ip;
    int port;
    char *replica_ids;
    int replica_count;
    int verified_replicas;
    bool redirected;
} shardControl;

static shardControl *pending, *control;
static shardReplicationAttachment attachment;
static upstreamReplicationData applied, received;
static long long received_at_local_offset = -1;
static bool resume_after_promotion;
static unsigned int probe_index;
static int probe_interval = 1;
static mstime_t last_attempt, last_verified;

bool clusterShardHasUpstream(void) {
    if (!server.cluster_enabled) return false;
    const clusterMsgPingExtCcrShardPeers *snapshot = clusterGetCcrShardPeers();
    return attachment.port || (snapshot && snapshot->role == CCR_DOWNSTREAM);
}

const shardReplicationAttachment *clusterShardAttachment(void) {
    return attachment.port ? &attachment : NULL;
}

void clusterShardRecordApplied(client *primary) {
    memcpy(applied.shard_id, attachment.shard_id, CLUSTER_NAMELEN);
    memcpy(applied.replid, primary->repl_data->replid, sizeof(applied.replid));
    applied.reploff = primary->repl_data->reploff;
    applied.dbid = primary->db->id;
}

sds clusterShardReplicationInfo(sds info) {
    const clusterMsgPingExtCcrShardPeers *snapshot = clusterGetCcrShardPeers();
    if (!snapshot || snapshot->role != CCR_DOWNSTREAM) return info;
    int count = ntohs(snapshot->peer_count);
    info = sdscatprintf(info, "upstream_shard_id:%.*s\r\n", CLUSTER_NAMELEN, snapshot->peers[0].shard_id);
    if (clusterNodeIsPrimary(getMyClusterNode())) {
        bool connected = attachment.port && server.repl_state == REPL_STATE_CONNECTED;
        bool syncing = attachment.port && server.repl_state == REPL_STATE_TRANSFER;
        info = sdscatprintf(info, "upstream_link_status:%s\r\n"
                                  "upstream_topology_age_seconds:%lld\r\n"
                                  "upstream_sync_in_progress:%d\r\n"
                                  "last_successful_sync_duration_ms:%lld\r\n",
                            connected ? "up" : "down", last_verified ? (long long)((mstime() - last_verified) / 1000) : -1,
                            syncing, (long long)server.repl_full_sync_complete_duration_ms);
        if (syncing) {
            bool bio = atomic_load_explicit(&server.replica_bio_disk_save_state, memory_order_acquire) !=
                       REPL_BIO_DISK_SAVE_STATE_NONE;
            long long total = bio ? server.bio_repl_transfer_size : server.repl_transfer_size;
            long long read = bio ? server.bio_repl_transfer_read : server.repl_transfer_read;
            info = sdscatprintf(info, "upstream_sync_total_bytes:%lld\r\n"
                                      "upstream_sync_read_bytes:%lld\r\n"
                                      "upstream_sync_left_bytes:%lld\r\n"
                                      "upstream_sync_perc:%.2f\r\n"
                                      "upstream_sync_last_io_seconds_ago:%lld\r\n",
                                total, read, total > 0 ? total - read : 0,
                                total > 0 ? 100.0 * read / total : 0.0,
                                (long long)(server.unixtime - server.repl_transfer_lastio));
        }
        if (!connected)
            info = sdscatprintf(info, "upstream_link_down_since_seconds:%lld\r\n",
                                server.repl_down_since ? (long long)(server.unixtime - server.repl_down_since) : -1);
        if (applied.replid[0] && !memcmp(applied.shard_id, snapshot->peers[0].shard_id, CLUSTER_NAMELEN)) {
            long long read = connected && server.primary ? server.primary->repl_data->read_reploff : applied.reploff;
            info = sdscatprintf(info, "upstream_replid:%s\r\ndownstream_applied_repl_offset:%lld\r\n"
                                      "downstream_read_repl_offset:%lld\r\n",
                                applied.replid, applied.reploff, read);
        } else {
            info = sdscat(info, "downstream_applied_repl_offset:1\r\ndownstream_read_repl_offset:1\r\n");
        }
    }
    info = sdscatprintf(info, "upstream_node_count:%d\r\n", count);
    for (int i = 0; i < count; i++) {
        const clusterMsgCcrPeer *peer = &snapshot->peers[i];
        info = sdscatprintf(info, "upstream_node%d:node_id=%.*s,role=%s,ip=%s,port=%u\r\n",
                            i, CLUSTER_NAMELEN, peer->node_id, peer->role ? "primary" : "replica",
                            peer->ip, (unsigned int)ntohs(peer->port));
        if (peer->role && attachment.port && server.repl_state == REPL_STATE_CONNECTED &&
            clusterNodeIsPrimary(getMyClusterNode()))
            info = sdscatprintf(info, "upstream_source_node_id:%.*s\r\n", CLUSTER_NAMELEN, peer->node_id);
    }
    return info;
}

/* A local replica can resume upstream only if its dataset is exactly at a
 * checkpoint. A newer local offset may already contain non-idempotent writes. */
int clusterShardReceivePosition(client *primary, const_sds position) {
    const size_t db_start = CLUSTER_NAMELEN + CONFIG_RUN_ID_SIZE + 2;
    if (!primary->flag.primary || !isClusterCcrDownstream() || clusterShardAttachment() ||
        sdslen(position) <= db_start || position[CLUSTER_NAMELEN] != ':' ||
        position[db_start - 1] != ':' || verifyClusterNodeId(position, CLUSTER_NAMELEN) != C_OK ||
        verifyClusterNodeId(position + CLUSTER_NAMELEN + 1, CONFIG_RUN_ID_SIZE) != C_OK)
        return C_ERR;

    const char *offset = strchr(position + db_start, ':');
    long long dbid, reploff;
    if (!offset || !string2ll(position + db_start, offset - position - db_start, &dbid) ||
        dbid < 0 || dbid >= server.dbnum ||
        !string2ll(offset + 1, sdslen(position) - (offset + 1 - position), &reploff) || reploff < 0)
        return C_ERR;

    memcpy(received.shard_id, position, CLUSTER_NAMELEN);
    memcpy(received.replid, position + CLUSTER_NAMELEN + 1, CONFIG_RUN_ID_SIZE);
    received.dbid = dbid;
    received.reploff = reploff;
    received_at_local_offset = primary->repl_data->read_reploff - sdslen(primary->querybuf) + primary->qb_applied;
    return C_OK;
}

void clusterShardPreparePromotion(void) {
    const clusterMsgPingExtCcrShardPeers *snapshot = clusterGetCcrShardPeers();
    resume_after_promotion = snapshot && snapshot->role == CCR_DOWNSTREAM && server.primary &&
                             received_at_local_offset == server.primary->repl_data->reploff &&
                             !memcmp(received.shard_id, snapshot->peers[0].shard_id, CLUSTER_NAMELEN) &&
                             !clusterIsAnySlotImporting() && !isAnySlotInManualMigratingState();
    received_at_local_offset = -1;
    if (resume_after_promotion) applied = received;
}

const upstreamReplicationData *clusterShardTakePromotionPosition(void) {
    if (!resume_after_promotion) return NULL;
    resume_after_promotion = false;
    return &applied;
}

static void sendShardPosition(void) {
    if (!server.primary || !applied.replid[0] || clusterIsAnySlotImporting() ||
        isAnySlotInManualMigratingState() ||
        memcmp(attachment.shard_id, applied.shard_id, CLUSTER_NAMELEN) || !listLength(server.replicas))
        return;
    sds position = sdscatprintf(sdsempty(), "%.*s:%s:%d:%lld", CLUSTER_NAMELEN, applied.shard_id,
                                applied.replid, applied.dbid, applied.reploff);
    sds command = sdscatfmt(sdsempty(), "*3\r\n$8\r\nREPLCONF\r\n$12\r\nccr-position\r\n$%U\r\n%S\r\n",
                            (unsigned long long)sdslen(position), position);
    replicationFeedStreamFromPrimaryStream(command, sdslen(command));
    sdsfree(command);
    sdsfree(position);
}

static void closeControl(shardControl *req) {
    if (!req) return;
    if (req->conn) {
        connSetPrivateData(req->conn, NULL);
        connClose(req->conn);
    }
    valkeyReaderFree(req->reader);
    sdsfree(req->request);
    sdsfree(req->shard_id);
    sdsfree(req->ip);
    zfree(req->replica_ids);
    zfree(req);
}

void clusterShardReplicateCleanup(client *c) {
    if (pending && pending->caller == c) {
        closeControl(pending);
        pending = NULL;
    }
}

static void finishValidation(shardControl *req, const char *error);

void clusterShardReplicationReset(void) {
    if (pending) finishValidation(pending, "Shard attachment canceled");
    closeControl(control);
    control = NULL;
    if (clusterNodeIsPrimary(getMyClusterNode())) {
        clusterMsgPingExtCcrShardPeers detached = {.role = CCR_DETACHED};
        clusterSetCcrShardPeers(&detached, sizeof(detached));
    }
    resume_after_promotion = false;
    received_at_local_offset = -1;
    last_verified = 0;
    last_attempt = 0;
    probe_index = 0;
    probe_interval = 1;
    attachment = (shardReplicationAttachment){0};
}

/* unblockClient owns cleanup until the request becomes the control link. */
static void finishValidation(shardControl *req, const char *error) {
    client *c = req->caller;
    if (!c) {
        serverAssert(req == control);
        closeControl(control);
        control = NULL;
        return;
    }
    if (error)
        addReplyError(c, error);
    else
        addReply(c, shared.ok);
    updateStatsOnUnblock(c, 0, 0, error ? ERROR_COMMAND_FAILED : 0);
    c->flag.pending_command = 0;
    unblockClient(c, 1);
}

static bool replyEquals(valkeyReply *r, const char *text) {
    return r && r->str && r->len == strlen(text) && !memcmp(r->str, text, r->len);
}

static valkeyReply *replyField(valkeyReply *map, const char *key) {
    if (map->type != VALKEY_REPLY_ARRAY || map->elements % 2) return NULL;
    for (size_t i = 0; i < map->elements; i += 2)
        if (replyEquals(map->element[i], key)) return map->element[i + 1];
    return NULL;
}

static int comparePeerIds(const void *left, const void *right) {
    const clusterMsgCcrPeer *a = left, *b = right;
    return memcmp(a->node_id, b->node_id, CLUSTER_NAMELEN);
}

static clusterMsgPingExtCcrShardPeers *readTopology(valkeyReply *shard, shardControl *req) {
    valkeyReply *nodes = replyField(shard, "nodes");
    if (!replyEquals(replyField(shard, "id"), req->shard_id) ||
        !nodes || nodes->type != VALKEY_REPLY_ARRAY || !nodes->elements || nodes->elements > 256)
        return NULL;

    size_t primaries = 0;
    clusterMsgPingExtCcrShardPeers *result = zcalloc(sizeof(*result) + nodes->elements * sizeof(clusterMsgCcrPeer));
    result->role = CCR_DOWNSTREAM;
    result->peer_count = htons(nodes->elements);
    for (size_t i = 0; i < nodes->elements; i++) {
        valkeyReply *node = nodes->element[i];
        valkeyReply *name = replyField(node, "id");
        valkeyReply *role = replyField(node, "role");
        valkeyReply *ip = replyField(node, "ip");
        valkeyReply *port = replyField(node, server.tls_replication ? "tls-port" : "port");
        bool primary = replyEquals(role, "master");
        /* A standalone shard primary may not have learned its own IP yet. */
        char peer_ip[NET_IP_STR_LEN];
        const char *address = ip ? ip->str : NULL;
        if (primary && address && !ip->len && connAddrPeerName(req->conn, peer_ip, sizeof(peer_ip), NULL) == 0)
            address = peer_ip;
        struct in6_addr addr;
        if (!name || !name->str || name->len != CLUSTER_NAMELEN || verifyClusterNodeId(name->str, CLUSTER_NAMELEN) != C_OK ||
            (!primary && !replyEquals(role, "replica")) || !ip || !ip->str || ip->len != strlen(ip->str) ||
            inet_pton(strchr(address, ':') ? AF_INET6 : AF_INET, address, &addr) != 1 ||
            !port || port->type != VALKEY_REPLY_INTEGER || port->integer < 1 || port->integer > UINT16_MAX) {
            zfree(result);
            return NULL;
        }
        primaries += primary;
        clusterMsgCcrPeer *peer = &result->peers[i];
        memcpy(peer->shard_id, req->shard_id, CLUSTER_NAMELEN);
        memcpy(peer->node_id, name->str, CLUSTER_NAMELEN);
        valkey_strlcpy(peer->ip, address, sizeof(peer->ip));
        peer->port = htons(port->integer);
        peer->role = primary;
    }
    if (primaries == 1) {
        qsort(result->peers, nodes->elements, sizeof(clusterMsgCcrPeer), comparePeerIds);
        size_t i = 1;
        while (i < nodes->elements && comparePeerIds(&result->peers[i - 1], &result->peers[i])) i++;
        if (i == nodes->elements) return result;
    }
    zfree(result);
    return NULL;
}

static shardReplicationLocal localState(void) {
    clusterNode *me = getMyClusterNode();
    shardReplicationLocal local = {clusterNodeIsPrimary(me),
                                   isClusterCcrDownstream() ? SHARD_ROLE_DOWNSTREAM : SHARD_ROLE_UPSTREAM, NULL, 0};
    return local;
}

static const char *validationError(shardReplicationResult result) {
    switch (result) {
    case SHARD_REPL_INVALID_IP: return "Invalid upstream IP address";
    case SHARD_REPL_INVALID_PORT: return "Invalid upstream port";
    case SHARD_REPL_NOT_PRIMARY: return "Run CLUSTER SHARDREPLICATE on the downstream shard primary";
    case SHARD_REPL_NOT_DOWNSTREAM: return "Expected downstream CCR role (cluster-ccr-role downstream)";
    case SHARD_REPL_REPLICA_UNVERIFIED: return "Cannot verify CCR role of downstream replica";
    case SHARD_REPL_CONFLICT: return "Another shard in this downstream cluster already replicates from the requested upstream shard";
    case SHARD_REPL_WRONG_SHARD: return "Upstream primary belongs to a different shard";
    default: return "Could not verify upstream shard";
    }
}

static void acceptTopology(shardControl *req, valkeyReply *reply) {
    clusterMsgPingExtCcrShardPeers *snapshot = readTopology(reply, req);
    if (!snapshot || !clusterNodeIsPrimary(getMyClusterNode()) || !isClusterCcrDownstream()) {
        zfree(snapshot);
        finishValidation(req, "Could not verify the paired upstream shard topology");
        return;
    }
    if (req->caller) {
        client *c = req->caller;
        clusterNode *me = getMyClusterNode();
        if (clusterNodeNumReplicas(me) != req->replica_count) {
            zfree(snapshot);
            finishValidation(req, "Downstream replicas changed during validation");
            return;
        }
        for (int i = 0; i < req->replica_count; i++) {
            clusterNode *replica = clusterLookupNode(req->replica_ids + i * CLUSTER_NAMELEN, CLUSTER_NAMELEN);
            if (!replica || clusterNodeGetPrimary(replica) != me) {
                zfree(snapshot);
                finishValidation(req, "Downstream replicas changed during validation");
                return;
            }
        }
        shardReplicationLocal local = localState();
        shardReplicationUpstream remote = {SHARD_ROLE_UPSTREAM, req->shard_id, true, req->shard_id, clusterCcrUpstreamClaimed(req->shard_id)};
        shardReplicationAttachment next = attachment;
        shardReplicationResult result = clusterShardReplicatePrepare(objectGetVal(c->argv[2]), objectGetVal(c->argv[3]),
                                                                     &local, &remote, &next);
        if (result != SHARD_REPL_ATTACH || attachment.port || server.primary_host) {
            zfree(snapshot);
            finishValidation(req, result == SHARD_REPL_UNCHANGED ? NULL : result == SHARD_REPL_ATTACH ? "Detach the current upstream before replacing it"
                                                                                                      : validationError(result));
            return;
        }
        if (replicationStartShardStream(next.ip, next.port) != C_OK) {
            zfree(snapshot);
            finishValidation(req, "Could not start upstream replication");
            return;
        }
        attachment = next;
        pending = NULL;
        control = req;
        last_attempt = mstime();
    }
    size_t len = sizeof(*snapshot) + ntohs(snapshot->peer_count) * sizeof(clusterMsgCcrPeer);
    if (clusterSetCcrShardPeers(snapshot, len) == C_OK) {
        last_verified = mstime();
        probe_interval = 1;
        probe_index = 0;
        if (!req->caller && (strcmp(req->ip, attachment.ip) || req->port != attachment.port)) {
            valkey_strlcpy(attachment.ip, req->ip, sizeof(attachment.ip));
            attachment.port = req->port;
            replicationSwitchShardStream(attachment.ip, attachment.port);
        }
    }
    zfree(snapshot);
    req->phase = SHARD_IDLE;
    if (req->caller) {
        finishValidation(req, NULL);
        req->caller = NULL;
    }
}

static void writeControl(connection *conn);
static int connectNextControl(shardControl *req);

static void sendControl(shardControl *req, shardPhase phase, sds command) {
    req->request = command;
    req->phase = phase;
    req->sent = 0;
    req->received = 0;
    req->elements = 0;
    if (connSetWriteHandler(req->conn, writeControl) == C_ERR)
        finishValidation(req, "Cannot write to upstream");
}

static void requestInfo(shardControl *req) {
    sendControl(req, SHARD_INFO, sdsnew("*3\r\n$7\r\nCLUSTER\r\n$4\r\nINFO\r\n$3\r\nCCR\r\n"));
}

static void handleControlReply(shardControl *req, valkeyReply *reply) {
    if (req->phase == SHARD_AUTH) {
        if (reply->type != VALKEY_REPLY_STATUS || !replyEquals(reply, "OK"))
            finishValidation(req, "Upstream authentication failed");
        else
            requestInfo(req);
        return;
    }
    if (reply->type == VALKEY_REPLY_ERROR) {
        const char *error = req->phase == SHARD_INFO ? "Upstream rejected CLUSTER INFO" : req->phase == SHARD_ROLE ? "Upstream rejected ROLE"
                                                                                                                   : "Upstream rejected CLUSTER SHARDS";
        finishValidation(req, error);
        return;
    }
    if (req->phase == SHARD_INFO) {
        if (req->verified_replicas < req->replica_count) {
            const char *info = reply->type == VALKEY_REPLY_STRING ? reply->str : NULL;
            if (!info || !strstr(info, "\r\nrole:downstream\r\n")) {
                finishValidation(req, "Expected downstream CCR role on local replica");
                return;
            }
            req->verified_replicas++;
            if (connectNextControl(req) != C_OK) finishValidation(req, "Cannot connect to shard member");
            return;
        }
        const char *field = "\r\nlocal_shard_id:";
        const char *info = reply->type == VALKEY_REPLY_STRING ? reply->str : NULL;
        const char *id = info ? strstr(info, field) : NULL;
        if (!id || !strstr(info, "\r\nrole:upstream\r\n")) {
            finishValidation(req, "Expected upstream CCR role and local_shard_id");
            return;
        }
        id += strlen(field);
        if (strcspn(id, "\r\n") != CLUSTER_NAMELEN || verifyClusterNodeId(id, CLUSTER_NAMELEN) != C_OK ||
            !memcmp(id, clusterNodeGetShardId(getMyClusterNode()), CLUSTER_NAMELEN) ||
            (attachment.port && memcmp(id, attachment.shard_id, CLUSTER_NAMELEN))) {
            finishValidation(req, "Invalid or unexpected upstream shard ID");
            return;
        }
        sdsfree(req->shard_id);
        req->shard_id = sdsnewlen(id, CLUSTER_NAMELEN);
        sendControl(req, SHARD_ROLE, sdsnew("*1\r\n$4\r\nROLE\r\n"));
    } else if (req->phase == SHARD_ROLE) {
        if (reply->type != VALKEY_REPLY_ARRAY || !reply->elements || !replyEquals(reply->element[0], "master")) {
            if (!req->caller && !req->redirected && server.repl_state != REPL_STATE_CONNECTED) {
                sendControl(req, SHARD_DISCOVER, sdsnew("*2\r\n$7\r\nCLUSTER\r\n$7\r\nMYSHARD\r\n"));
            } else {
                finishValidation(req, "Upstream endpoint is not a primary");
            }
            return;
        }
        if (req->caller) {
            sendControl(req, SHARD_COMPARE, sdsnew("*2\r\n$7\r\nCLUSTER\r\n$6\r\nSHARDS\r\n"));
            return;
        }
        sendControl(req, SHARD_TOPOLOGY, sdsnew("*2\r\n$7\r\nCLUSTER\r\n$7\r\nMYSHARD\r\n"));
    } else if (req->phase == SHARD_DISCOVER) {
        clusterMsgPingExtCcrShardPeers *snapshot = readTopology(reply, req);
        if (!snapshot) {
            finishValidation(req, "Could not discover the upstream primary");
            return;
        }
        for (int i = 0; i < ntohs(snapshot->peer_count); i++) {
            const clusterMsgCcrPeer *peer = &snapshot->peers[i];
            if (!peer->role) continue;
            sdsfree(req->ip);
            req->ip = sdsnew(peer->ip);
            req->port = ntohs(peer->port);
            break;
        }
        zfree(snapshot);
        req->redirected = true;
        if (connectNextControl(req) != C_OK) finishValidation(req, "Cannot connect to the discovered upstream primary");
    } else if (req->phase == SHARD_COMPARE) {
        shardSlotMap *remote = NULL;
        const char *error = parseClusterShardsReply(reply, &remote);
        bool match = false;
        if (!error) {
            shardSlotMap *local = buildLocalShardSlotMap();
            slotMigrationPlan plan;
            sds diff_error = compareShardSlotMaps(local, remote, &plan);
            if (!diff_error && local->shard_count == remote->shard_count && !plan.range_count) {
                const char *id = clusterNodeGetShardId(getMyClusterNode());
                for (int i = 0; i < local->shard_count; i++) {
                    shardMapEntry *shard = &local->shards[i];
                    if (!memcmp(shard->id, id, CLUSTER_NAMELEN) &&
                        !memcmp(shard->partner->id, req->shard_id, CLUSTER_NAMELEN)) {
                        match = true;
                        break;
                    }
                }
            }
            sdsfree(diff_error);
            zfree(plan.slot_ranges);
            freeShardSlotMap(local);
            freeShardSlotMap(remote);
        }
        if (!match) {
            finishValidation(req, "Cluster slot layouts or shard pairing do not match");
            return;
        }
        sendControl(req, SHARD_TOPOLOGY, sdsnew("*2\r\n$7\r\nCLUSTER\r\n$7\r\nMYSHARD\r\n"));
    } else {
        acceptTopology(req, reply);
    }
}

static void readControl(connection *conn) {
    shardControl *req = connGetPrivateData(conn);
    if (!req) return;
    char buf[PROTO_IOBUF_LEN];
    int n = connRead(conn, buf, sizeof(buf));
    if (n < 0 && connGetState(conn) == CONN_STATE_CONNECTED) return;
    if (n <= 0 || mstime() >= req->deadline) {
        finishValidation(req, "Upstream validation connection closed or timed out");
        return;
    }
    req->received += n;
    void *reply = NULL;
    if (req->received > 8 * 1024 * 1024 || valkeyReaderFeed(req->reader, buf, n) != VALKEY_OK ||
        valkeyReaderGetReply(req->reader, &reply) != VALKEY_OK) {
        finishValidation(req, "Invalid upstream reply");
        return;
    }
    if (!reply) return;
    connSetReadHandler(conn, NULL);
    if (req->reader->pos != req->reader->len)
        finishValidation(req, "Unexpected trailing upstream data");
    else
        handleControlReply(req, reply);
    freeReplyObject(reply);
}

static void writeControl(connection *conn) {
    shardControl *req = connGetPrivateData(conn);
    if (!req) return;
    int n = connWrite(conn, req->request + req->sent, sdslen(req->request) - req->sent);
    if (n < 0 && connGetState(conn) == CONN_STATE_CONNECTED) return;
    if (n <= 0) {
        finishValidation(req, "Upstream validation write failed");
        return;
    }
    req->sent += n;
    if (req->sent < sdslen(req->request)) return;
    sdsfree(req->request);
    req->request = NULL;
    connSetWriteHandler(conn, NULL);
    if (connSetReadHandler(conn, readControl) == C_ERR) finishValidation(req, "Cannot read from upstream");
}

static void connectedControl(connection *conn) {
    shardControl *req = connGetPrivateData(conn);
    if (!req) return;
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        finishValidation(req, "Cannot connect to upstream primary");
        return;
    }
    if (!server.primary_auth) {
        requestInfo(req);
        return;
    }
    sds auth = server.primary_user ? sdscatprintf(sdsempty(), "*3\r\n$4\r\nAUTH\r\n$%zu\r\n%s\r\n",
                                                  strlen(server.primary_user), server.primary_user)
                                   : sdsnew("*2\r\n$4\r\nAUTH\r\n");
    auth = sdscatfmt(auth, "$%U\r\n%S\r\n", (unsigned long long)sdslen(server.primary_auth), server.primary_auth);
    sendControl(req, SHARD_AUTH, auth);
}

/* Bound allocations from nested RESP arrays before constructing the reply. */
static void *controlArray(const valkeyReadTask *task, size_t count) {
    shardControl *req = task->privdata;
    if (req->reader->ridx > 8 || count > 131072 - req->elements) return NULL;
    req->elements += count;
    return req->create_array(task, count);
}

static int connectNextControl(shardControl *req) {
    if (req->conn) {
        connSetPrivateData(req->conn, NULL);
        connClose(req->conn);
    }
    req->conn = NULL;
    const char *ip = req->ip;
    int port = req->port;
    if (req->verified_replicas < req->replica_count) {
        char *id = req->replica_ids + req->verified_replicas * CLUSTER_NAMELEN;
        clusterNode *replica = clusterLookupNode(id, CLUSTER_NAMELEN);
        if (!replica || clusterNodeGetPrimary(replica) != getMyClusterNode()) return C_ERR;
        ip = clusterNodeIp(replica, NULL);
        port = getNodeDefaultReplicationPort(replica);
    }
    req->conn = connCreate(connTypeOfReplication());
    if (!req->conn) return C_ERR;
    connSetPrivateData(req->conn, req);
    return connConnect(req->conn, ip, port, server.bind_source_addr, 0, connectedControl);
}

static shardControl *connectControl(client *caller, const char *ip, int port) {
    shardControl *req = zcalloc(sizeof(*req));
    req->caller = caller;
    req->deadline = mstime() + server.repl_timeout * 1000LL;
    req->reader = valkeyReaderCreate();
    if (!req->reader) {
        zfree(req);
        return NULL;
    }
    req->functions = *req->reader->fn;
    req->create_array = req->functions.createArray;
    req->functions.createArray = controlArray;
    req->reader->fn = &req->functions;
    req->reader->privdata = req;
    req->ip = sdsnew(ip);
    req->port = port;
    if (caller) {
        clusterNode *me = getMyClusterNode();
        req->replica_count = clusterNodeNumReplicas(me);
        req->replica_ids = zmalloc((size_t)req->replica_count * CLUSTER_NAMELEN);
        for (int i = 0; i < req->replica_count; i++) {
            memcpy(req->replica_ids + i * CLUSTER_NAMELEN,
                   clusterNodeGetName(clusterNodeGetReplica(me, i)), CLUSTER_NAMELEN);
        }
    }
    if (connectNextControl(req) == C_ERR) {
        closeControl(req);
        return NULL;
    }
    return req;
}

void clusterShardReplicationCron(void) {
    if (!server.cluster_enabled) return;
    clusterRefreshCcrDownstreams();
    if (pending && (!clusterNodeIsPrimary(getMyClusterNode()) || !isClusterCcrDownstream()))
        finishValidation(pending, "Downstream shard changed during validation");
    if (!attachment.port && isClusterCcrDownstream() && clusterNodeIsPrimary(getMyClusterNode()) &&
        !server.primary_host) {
        const clusterMsgPingExtCcrShardPeers *snapshot = clusterGetCcrShardPeers();
        if (snapshot && snapshot->role == CCR_DOWNSTREAM) {
            for (int i = 0; i < ntohs(snapshot->peer_count); i++) {
                const clusterMsgCcrPeer *peer = &snapshot->peers[i];
                if (!peer->role) continue;
                if (replicationStartShardStream(peer->ip, ntohs(peer->port)) != C_OK) return;
                valkey_strlcpy(attachment.ip, peer->ip, sizeof(attachment.ip));
                attachment.port = ntohs(peer->port);
                memcpy(attachment.shard_id, peer->shard_id, CLUSTER_NAMELEN);
                break;
            }
        }
    }
    if (!attachment.port) return;
    if (!clusterNodeIsPrimary(getMyClusterNode()) || !isClusterCcrDownstream()) {
        replicationUnsetPrimary();
        return;
    }
    sendShardPosition();
    mstime_t now = mstime();
    if (control && control->phase != SHARD_IDLE) {
        if (now >= control->deadline) {
            closeControl(control);
            control = NULL;
            last_attempt = now;
        }
        return;
    }
    bool connected = server.repl_state == REPL_STATE_CONNECTED;
    if (now - last_attempt < 1000LL * (connected ? 1 : probe_interval)) return;
    last_attempt = now;
    if (!control) {
        const clusterMsgPingExtCcrShardPeers *snapshot = clusterGetCcrShardPeers();
        if (server.repl_state != REPL_STATE_CONNECTED && snapshot && snapshot->role == CCR_DOWNSTREAM) {
            int count = ntohs(snapshot->peer_count);
            const clusterMsgCcrPeer *peer = &snapshot->peers[probe_index++ % count];
            control = connectControl(NULL, peer->ip, ntohs(peer->port));
            if (control) control->deadline = now + 1000LL * probe_interval;
            if (probe_index % count == 0 && probe_interval < 5) probe_interval++;
        } else {
            control = connectControl(NULL, attachment.ip, attachment.port);
        }
    } else {
        control->redirected = false;
        control->deadline = now + server.repl_timeout * 1000LL;
        requestInfo(control);
    }
}

void clusterCommandShardReplicate(client *c) {
    sds ip = objectGetVal(c->argv[2]);
    sds port = objectGetVal(c->argv[3]);
    shardReplicationLocal local = localState();
    shardReplicationAttachment next = attachment;
    shardReplicationResult result = clusterShardReplicatePrepare(ip, port, &local, NULL, &next);
    if (result == SHARD_REPL_DETACH || result == SHARD_REPL_UNCHANGED) {
        if (pending) finishValidation(pending, "Shard attachment canceled");
        if (result == SHARD_REPL_DETACH)
            replicationUnsetPrimary();
        else
            clusterShardReplicationReset();
        addReply(c, shared.ok);
        return;
    }
    if (result != SHARD_REPL_NEED_UPSTREAM) {
        addReplyError(c, validationError(result));
        return;
    }
    if (pending || (server.primary_host && !attachment.port)) {
        addReplyError(c, "A downstream attachment is already being validated");
        return;
    }
    if (c->flag.deny_blocking || isReplicatedClient(c) || !c->conn) {
        addReplyError(c, "CLUSTER SHARDREPLICATE requires a blocking client");
        return;
    }
    long long number;
    if (!string2ll(port, sdslen(port), &number)) {
        addReplyError(c, validationError(SHARD_REPL_INVALID_PORT));
        return;
    }
    pending = connectControl(c, ip, (int)number);
    if (!pending) {
        addReplyError(c, "Cannot connect to upstream primary");
        return;
    }
    initClientBlockingState(c);
    c->bstate->timeout = pending->deadline;
    blockClient(c, BLOCKED_SHARDREPLICATE);
}

/* --- CCR topology reporting -------------------------------------------- */

static bool getDownstreamPeer(client *replica, clusterMsgCcrPeer *peer) {
    ClientReplicationData *repl = replica->repl_data;
    if (!repl->ccr_shard_id || !repl->replica_nodeid || !repl->replica_listening_port) return false;
    char ip[NET_IP_STR_LEN];
    const char *address = repl->replica_addr;
    if (!address) {
        if (connAddrPeerName(replica->conn, ip, sizeof(ip), NULL) == -1) return false;
        address = ip;
    }
    struct in6_addr addr;
    if (inet_pton(AF_INET, address, &addr) != 1 && inet_pton(AF_INET6, address, &addr) != 1) return false;
    memcpy(peer->shard_id, repl->ccr_shard_id, CLUSTER_NAMELEN);
    memcpy(peer->node_id, repl->replica_nodeid, CLUSTER_NAMELEN);
    valkey_strlcpy(peer->ip, address, sizeof(peer->ip));
    peer->port = htons(repl->replica_listening_port);
    peer->role = 1;
    return true;
}

void clusterRefreshCcrDownstreams(void) {
    if (isClusterCcrDownstream() || !clusterNodeIsPrimary(getMyClusterNode())) return;
    const clusterMsgPingExtCcrShardPeers *previous = clusterGetCcrShardPeers();
    size_t count = previous && previous->role == CCR_UPSTREAM ? ntohs(previous->peer_count) : 0;
    size_t capacity = count + listLength(server.replicas);
    if (!capacity) return;
    if (capacity > 256) capacity = 256;
    if (count > capacity) count = capacity;
    clusterMsgPingExtCcrShardPeers *updated = zcalloc(sizeof(*updated) + capacity * sizeof(clusterMsgCcrPeer));
    if (count) memcpy(updated->peers, previous->peers, count * sizeof(clusterMsgCcrPeer));

    listIter li;
    listRewind(server.replicas, &li);
    listNode *ln;
    while ((ln = listNext(&li))) {
        clusterMsgCcrPeer peer = {0};
        if (!getDownstreamPeer(listNodeValue(ln), &peer)) continue;
        size_t i = 0;
        while (i < count && memcmp(updated->peers[i].shard_id, peer.shard_id, CLUSTER_NAMELEN)) i++;
        if (i == capacity) continue;
        updated->peers[i] = peer;
        if (i == count) count++;
    }
    if (count) {
        updated->role = CCR_UPSTREAM;
        updated->peer_count = htons(count);
        clusterSetCcrShardPeers(updated, sizeof(*updated) + count * sizeof(clusterMsgCcrPeer));
    }
    zfree(updated);
}

static sds appendCcrUpstreamInfo(sds info) {
    const replBacklog *backlog = server.repl_backlog;
    info = sdscatprintf(info,
                        "upstream_replid:%s\r\n"
                        "upstream_replid2:%s\r\n"
                        "upstream_repl_offset:%lld\r\n"
                        "upstream_second_repl_offset:%lld\r\n"
                        "repl_backlog_active:%d\r\n"
                        "repl_backlog_size:%lld\r\n"
                        "repl_backlog_first_byte_offset:%lld\r\n"
                        "repl_backlog_histlen:%lld\r\n",
                        server.replid, server.replid2, server.primary_repl_offset, server.second_replid_offset,
                        backlog != NULL, (long long)server.repl_backlog_size, backlog ? backlog->offset : 0,
                        backlog ? backlog->histlen : 0);
    listIter li;
    listRewind(server.replicas, &li);
    listNode *ln;
    int count = 0;
    while ((ln = listNext(&li))) {
        client *replica = listNodeValue(ln);
        ClientReplicationData *repl = replica->repl_data;
        clusterMsgCcrPeer peer = {0};
        if (!getDownstreamPeer(replica, &peer)) continue;
        bool online = repl->repl_state == REPLICA_STATE_ONLINE;
        info = sdscatprintf(info, "downstream%d:shard_id=%.*s,node_id=%.*s,ip=%s,port=%u,state=%s,offset=%lld,lag=%lld\r\n",
                            count++, CLUSTER_NAMELEN, peer.shard_id, CLUSTER_NAMELEN, peer.node_id, peer.ip,
                            (unsigned int)ntohs(peer.port), replstateToString(repl->repl_state),
                            repl->repl_ack_off, online ? (long long)(server.unixtime - repl->repl_ack_time) : 0);
    }
    return sdscatprintf(info, "connected_downstreams:%d\r\n", count);
}

sds genClusterCcrInfoString(sds info) {
    clusterNode *node = getMyClusterNode();
    bool downstream = isClusterCcrDownstream();
    info = sdscatprintf(info, "# CCR\r\nrole:%s\r\nlocal_shard_id:%.*s\r\n",
                        downstream ? "downstream" : "upstream", CLUSTER_NAMELEN, clusterNodeGetShardId(node));

    if (downstream)
        info = clusterShardReplicationInfo(info);
    else if (clusterNodeIsPrimary(node))
        return appendCcrUpstreamInfo(info);
    return sdscat(info, "connected_downstreams:0\r\n");
}
