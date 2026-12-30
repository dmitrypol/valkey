/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "cluster_shardreplicate.h"
#include "cluster_migrateslots.h"

#include <arpa/inet.h>
#include <strings.h>
#include <valkey/valkey.h>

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
} shardControl;

static shardControl *pending, *control;
static shardReplicationAttachment attachment;
static upstreamReplicationData applied;
static sds topology;
static mstime_t last_attempt, last_verified;
static long long topology_version, refreshes;

/* These inputs are node-local and opt-in until the CCR role and ownership
 * providers are available. Never infer a downstream role from read-only mode. */
static shardReplicationRole debug_role;
static bool debug_conflict;

bool clusterShardReplicationDownstream(void) {
    return debug_role == SHARD_ROLE_DOWNSTREAM;
}

const shardReplicationAttachment *clusterShardAttachment(void) {
    return attachment.port ? &attachment : NULL;
}

void clusterShardRecordApplied(client *primary) {
    memcpy(applied.shard_id, attachment.shard_id, CLUSTER_NAMELEN);
    memcpy(applied.replid, primary->repl_data->replid, sizeof(applied.replid));
    applied.reploff = primary->repl_data->reploff;
}

static bool singleShardPrimary(void) {
    return server.cluster_enabled && clusterNodeIsPrimary(getMyClusterNode()) &&
           getMyShardSlotCount() == CLUSTER_SLOTS && !isAnySlotInManualMigratingState() &&
           !clusterIsAnySlotImporting() && !clusterIsAnySlotExporting();
}

void clusterDebugShardReplicate(client *c) {
    if (!server.cluster_enabled) {
        addReplyError(c, "This instance has cluster support disabled");
        return;
    }
    if (c->argc == 4 && !strcasecmp(objectGetVal(c->argv[2]), "verify")) {
        sds id = objectGetVal(c->argv[3]);
        if (debug_role != SHARD_ROLE_UPSTREAM || !singleShardPrimary() || server.primary_host ||
            sdslen(id) != CLUSTER_NAMELEN || memcmp(id, clusterNodeGetShardId(getMyClusterNode()), CLUSTER_NAMELEN)) {
            addReplyError(c, "Upstream shard identity or role changed");
            return;
        }
    } else if (pending || attachment.port) {
        addReplyError(c, "Detach the shard before changing the test CCR role");
        return;
    } else if (c->argc == 3 && !strcasecmp(objectGetVal(c->argv[2]), "clear")) {
        debug_role = SHARD_ROLE_UNKNOWN;
        debug_conflict = false;
    } else if (c->argc == 4 && !strcasecmp(objectGetVal(c->argv[2]), "set")) {
        char *scenario = objectGetVal(c->argv[3]);
        if (strcasecmp(scenario, "upstream") && strcasecmp(scenario, "downstream") && strcasecmp(scenario, "conflict")) {
            addReplyError(c, "Unknown SHARDREPLICATE scenario");
            return;
        }
        debug_conflict = !strcasecmp(scenario, "conflict");
        debug_role = !strcasecmp(scenario, "upstream") ? SHARD_ROLE_UPSTREAM : SHARD_ROLE_DOWNSTREAM;
    } else {
        addReplySubcommandSyntaxError(c);
        return;
    }
    addReply(c, shared.ok);
}

/* Expose diagnostics only on nodes explicitly enrolled via DEBUG. */
sds clusterShardReplicationInfo(sds info) {
    if (debug_role == SHARD_ROLE_UNKNOWN) return info;
    info = sdscatprintf(info, "\r\n# CCR\r\nrole:%s\r\nlocal_shard_id:%.*s\r\n",
                        clusterShardReplicationDownstream() ? "downstream" : "upstream",
                        CLUSTER_NAMELEN, clusterNodeGetShardId(getMyClusterNode()));
    if (debug_role == SHARD_ROLE_UPSTREAM)
        return sdscatprintf(info, "upstream_replid:%s\r\nupstream_replid2:%s\r\n"
                                  "upstream_repl_offset:%lld\r\nupstream_second_repl_offset:%lld\r\n",
                            server.replid, server.replid2, server.primary_repl_offset, server.second_replid_offset);
    if (!attachment.port) return info;
    info = sdscatprintf(info, "upstream_shard_id:%.*s\r\nupstream_link_status:%s\r\n"
                              "upstream_topology_age_seconds:%lld\r\nupstream_topology_version:%lld\r\n"
                              "upstream_topology_refreshes:%lld\r\n",
                        CLUSTER_NAMELEN, attachment.shard_id, server.repl_state == REPL_STATE_CONNECTED ? "up" : "down",
                        (long long)((mstime() - last_verified) / 1000), topology_version, refreshes);
    if (applied.replid[0] && !memcmp(applied.shard_id, attachment.shard_id, CLUSTER_NAMELEN))
        info = sdscatprintf(info, "upstream_replid:%s\r\ndownstream_applied_repl_offset:%lld\r\n",
                            applied.replid, applied.reploff);
    if (topology) info = sdscatsds(info, topology);
    return info;
}

static void closeControl(shardControl *req) {
    if (!req) return;
    connSetPrivateData(req->conn, NULL);
    connClose(req->conn);
    valkeyReaderFree(req->reader);
    sdsfree(req->request);
    sdsfree(req->shard_id);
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
    sdsfree(topology);
    topology = NULL;
    attachment = (shardReplicationAttachment){0};
    refreshes = topology_version = 0;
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

/* Until SHARDCOMPARE is available, only accept an unambiguous one-shard
 * pairing covering every slot. SHARDS supplies the MYSHARD data in this case. */
static sds readTopology(valkeyReply *reply, shardControl *req) {
    if (reply->type != VALKEY_REPLY_ARRAY || reply->elements != 1) return NULL;
    valkeyReply *shard = reply->element[0];
    valkeyReply *slots = replyField(shard, "slots");
    valkeyReply *nodes = replyField(shard, "nodes");
    if (!replyEquals(replyField(shard, "id"), req->shard_id) || !slots || slots->type != VALKEY_REPLY_ARRAY ||
        slots->elements != 2 || slots->element[0]->type != VALKEY_REPLY_INTEGER || slots->element[0]->integer != 0 ||
        slots->element[1]->type != VALKEY_REPLY_INTEGER || slots->element[1]->integer != CLUSTER_SLOTS - 1 ||
        !nodes || nodes->type != VALKEY_REPLY_ARRAY || !nodes->elements)
        return NULL;

    size_t primaries = 0;
    sds result = sdscatprintf(sdsempty(), "upstream_node_count:%zu\r\n", nodes->elements);
    for (size_t i = 0; i < nodes->elements; i++) {
        valkeyReply *node = nodes->element[i];
        valkeyReply *name = replyField(node, "id");
        valkeyReply *role = replyField(node, "role");
        valkeyReply *ip = replyField(node, "ip");
        valkeyReply *port = replyField(node, server.tls_replication ? "tls-port" : "port");
        bool primary = replyEquals(role, "master");
        /* A standalone shard primary may not have learned its own IP yet. */
        char peer[NET_IP_STR_LEN];
        const char *address = ip ? ip->str : NULL;
        if (primary && address && !ip->len && connAddrPeerName(req->conn, peer, sizeof(peer), NULL) == 0)
            address = peer;
        struct in6_addr addr;
        if (!name || !name->str || name->len != CLUSTER_NAMELEN || verifyClusterNodeId(name->str, CLUSTER_NAMELEN) != C_OK ||
            (!primary && !replyEquals(role, "replica")) || !ip || !ip->str || ip->len != strlen(ip->str) ||
            inet_pton(strchr(address, ':') ? AF_INET6 : AF_INET, address, &addr) != 1 ||
            !port || port->type != VALKEY_REPLY_INTEGER || port->integer < 1 || port->integer > UINT16_MAX) {
            sdsfree(result);
            return NULL;
        }
        primaries += primary;
        result = sdscatprintf(result, "upstream_node%zu:node_id=%s,role=%s,ip=%s,port=%lld\r\n",
                              i, name->str, primary ? "primary" : "replica", address, port->integer);
    }
    if (primaries == 1) return result;
    sdsfree(result);
    return NULL;
}

static shardReplicationLocal localState(void) {
    clusterNode *me = getMyClusterNode();
    shardReplicationLocal local = {clusterNodeIsPrimary(me), debug_role, NULL, clusterNodeNumReplicas(me)};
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
    sds snapshot = readTopology(reply, req);
    if (!snapshot || getClusterSize() != 1 || !singleShardPrimary() || !clusterShardReplicationDownstream()) {
        sdsfree(snapshot);
        finishValidation(req, "Expected matching single-shard clusters covering all slots");
        return;
    }
    if (req->caller) {
        client *c = req->caller;
        shardReplicationLocal local = localState();
        shardReplicationUpstream remote = {SHARD_ROLE_UPSTREAM, req->shard_id, true, req->shard_id, debug_conflict};
        shardReplicationAttachment next = attachment;
        shardReplicationResult result = clusterShardReplicatePrepare(objectGetVal(c->argv[2]), objectGetVal(c->argv[3]),
                                                                     &local, &remote, &next);
        if (result != SHARD_REPL_ATTACH || attachment.port || server.primary_host) {
            sdsfree(snapshot);
            finishValidation(req, result == SHARD_REPL_UNCHANGED ? NULL : result == SHARD_REPL_ATTACH ? "Detach the current upstream before replacing it"
                                                                                                      : validationError(result));
            return;
        }
        if (replicationStartShardStream(next.ip, next.port) != C_OK) {
            sdsfree(snapshot);
            finishValidation(req, "Could not start upstream replication");
            return;
        }
        attachment = next;
        pending = NULL;
        control = req;
        last_attempt = mstime();
    } else {
        refreshes++;
    }
    if (!topology || sdscmp(topology, snapshot)) topology_version++;
    sdsfree(topology);
    topology = snapshot;
    last_verified = mstime();
    req->phase = SHARD_IDLE;
    if (req->caller) {
        finishValidation(req, NULL);
        req->caller = NULL;
    }
}

static void writeControl(connection *conn);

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
    sendControl(req, SHARD_INFO, sdsnew("*2\r\n$7\r\nCLUSTER\r\n$4\r\nINFO\r\n"));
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
            finishValidation(req, "Upstream endpoint is not a primary");
            return;
        }
        sendControl(req, SHARD_TOPOLOGY, sdsnew("*2\r\n$7\r\nCLUSTER\r\n$6\r\nSHARDS\r\n"));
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

static shardControl *connectControl(client *caller, const char *ip, int port) {
    shardControl *req = zcalloc(sizeof(*req));
    req->caller = caller;
    req->deadline = mstime() + server.repl_timeout * 1000LL;
    req->conn = connCreate(connTypeOfReplication());
    req->reader = valkeyReaderCreate();
    if (!req->conn || !req->reader) {
        if (req->conn) connClose(req->conn);
        if (req->reader) valkeyReaderFree(req->reader);
        zfree(req);
        return NULL;
    }
    req->functions = *req->reader->fn;
    req->create_array = req->functions.createArray;
    req->functions.createArray = controlArray;
    req->reader->fn = &req->functions;
    req->reader->privdata = req;
    connSetPrivateData(req->conn, req);
    if (connConnect(req->conn, ip, port, server.bind_source_addr, 0, connectedControl) == C_ERR) {
        closeControl(req);
        return NULL;
    }
    return req;
}

void clusterShardReplicationCron(void) {
    if (pending && (getClusterSize() != 1 || !singleShardPrimary()))
        finishValidation(pending, "Downstream shard changed during validation");
    if (!attachment.port) return;
    if (getClusterSize() != 1 || !singleShardPrimary() || !clusterShardReplicationDownstream()) {
        replicationUnsetPrimary();
        return;
    }
    mstime_t now = mstime();
    if (control && control->phase != SHARD_IDLE) {
        if (now >= control->deadline) {
            closeControl(control);
            control = NULL;
            last_attempt = now;
        }
        return;
    }
    if (now - last_attempt < 1000) return;
    last_attempt = now;
    if (!control) {
        control = connectControl(NULL, attachment.ip, attachment.port);
    } else {
        control->deadline = now + server.repl_timeout * 1000LL;
        requestInfo(control);
    }
}

void clusterCommandShardReplicate(client *c) {
    if (debug_role != SHARD_ROLE_UNKNOWN && (!c->conn || !allowProtectedAction(server.enable_debug_cmd, c))) {
        addReplyError(c, "Test CCR roles require a DEBUG-enabled connection");
        return;
    }
    sds ip = objectGetVal(c->argv[2]);
    sds port = objectGetVal(c->argv[3]);
    shardReplicationLocal local = localState();
    shardReplicationAttachment next = attachment;
    shardReplicationResult result = clusterShardReplicatePrepare(ip, port, &local, NULL, &next);
    if (result == SHARD_REPL_DETACH || result == SHARD_REPL_UNCHANGED) {
        if (pending) finishValidation(pending, "Shard attachment canceled");
        if (result == SHARD_REPL_DETACH) replicationUnsetPrimary();
        addReply(c, shared.ok);
        return;
    }
    if (result != SHARD_REPL_NEED_UPSTREAM) {
        addReplyError(c, validationError(result));
        return;
    }
    if (pending || !singleShardPrimary() || getClusterSize() != 1 || (server.primary_host && !attachment.port)) {
        addReplyError(c, "Expected an idle single-node downstream cluster covering all slots");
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
