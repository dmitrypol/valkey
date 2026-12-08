/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "cluster.h"
#include "rio.h"

#include <arpa/inet.h>

static_assert(sizeof(clusterSlotToShardMap) == sizeof(uint32_t) + CLUSTER_SLOTS * sizeof(uint16_t),
              "The slot-to-shard map wire format must have no padding");

/* REPLCONF GET-SLOT-LAYOUT 1 returns a fixed-size RESP bulk string. The
 * diagnostic connection is independent of the active replication link. */
typedef struct slotToShardMapRequest {
    connection *conn;
    sds command;
    size_t sent;
    sds expected_prefix;
    sds response;
} slotToShardMapRequest;

void clusterReplySlotToShardMap(client *c) {
    clusterSlotToShardMap *map = zmalloc(sizeof(*map));
    clusterGetSlotToShardMap(map);
    addReplyBulkCBuffer(c, map, sizeof(*map));
    zfree(map);
}

static void addReplyShardLabel(client *c, uint16_t owner) {
    if (owner)
        addReplyBulkSds(c, sdscatprintf(sdsempty(), "shard-%u", ntohs(owner)));
    else
        addReplyNull(c);
}

typedef struct slotDiffRange {
    int first;
    int last;
    int next;
} slotDiffRange;

typedef struct slotDiffShard {
    int first_range;
    int last_range;
    int range_count;
} slotDiffShard;

/* Record differing ranges in slot order and chain them by downstream shard. */
static void replySlotDiff(client *c, const clusterSlotToShardMap *downstream, const clusterSlotToShardMap *upstream) {
    uint32_t downstream_count = ntohl(downstream->shards), upstream_count = ntohl(upstream->shards);
    slotDiffRange *ranges = zmalloc(CLUSTER_SLOTS * sizeof(*ranges));
    slotDiffShard *shards = zcalloc((CLUSTER_SLOTS + 1) * sizeof(*shards));
    int range_count = 0, shard_count = 0, slot_count = 0;
    for (int slot = 0; slot < CLUSTER_SLOTS;) {
        int first = slot++;
        uint16_t local = downstream->owners[first], remote = upstream->owners[first];
        if (local && local == remote) continue;
        while (slot < CLUSTER_SLOTS && downstream->owners[slot] == local && upstream->owners[slot] == remote) slot++;

        slotDiffShard *shard = &shards[ntohs(local)];
        if (shard->range_count) {
            ranges[shard->last_range].next = range_count;
        } else {
            shard->first_range = range_count;
            shard_count++;
        }
        shard->last_range = range_count;
        shard->range_count++;
        ranges[range_count++] = (slotDiffRange){first, slot - 1, -1};
        slot_count += slot - first;
    }

    addReplyMapLen(c, 4);
    addReplyBulkCString(c, "status");
    addReplyBulkCString(c, slot_count || downstream_count != upstream_count ? "MISMATCH" : "ALIGNED");
    addReplyBulkCString(c, "shard_counts");
    addReplyMapLen(c, 2);
    addReplyBulkCString(c, "downstream");
    addReplyLongLong(c, downstream_count);
    addReplyBulkCString(c, "upstream");
    addReplyLongLong(c, upstream_count);
    addReplyBulkCString(c, "mismatched_slots");
    addReplyLongLong(c, slot_count);
    addReplyBulkCString(c, "differences");
    addReplyArrayLen(c, shard_count);
    for (int i = 0; i <= CLUSTER_SLOTS; i++) {
        slotDiffShard *shard = &shards[i];
        if (!shard->range_count) continue;
        addReplyMapLen(c, 2);
        addReplyBulkCString(c, "downstream_shard");
        addReplyShardLabel(c, htons(i));
        addReplyBulkCString(c, "ranges");
        addReplyArrayLen(c, shard->range_count);
        for (int j = shard->first_range; j != -1; j = ranges[j].next) {
            slotDiffRange *range = &ranges[j];
            addReplyMapLen(c, 3);
            addReplyBulkCString(c, "first_slot");
            addReplyLongLong(c, range->first);
            addReplyBulkCString(c, "last_slot");
            addReplyLongLong(c, range->last);
            addReplyBulkCString(c, "upstream_shard");
            addReplyShardLabel(c, upstream->owners[range->first]);
        }
    }
    zfree(shards);
    zfree(ranges);
}

/* Called by unblockClient, including on timeout, external unblock or disconnect. */
void clusterCancelSlotDiff(client *c) {
    slotToShardMapRequest *req = c->bstate->slot_to_shard_map_request;
    connClose(req->conn);
    sdsfree(req->command);
    sdsfree(req->response);
    sdsfree(req->expected_prefix);
    zfree(req);
    c->bstate->slot_to_shard_map_request = NULL;
}

static void finishSlotToShardMap(client *c, const char *error) {
    if (error) addReplyError(c, error);
    updateStatsOnUnblock(c, 0, 0, error ? ERROR_COMMAND_FAILED : 0);
    unblockClient(c, 1);
}

static void readSlotToShardMap(connection *conn) {
    client *c = connGetPrivateData(conn);
    slotToShardMapRequest *req = c->bstate->slot_to_shard_map_request;
    size_t prefix = sdslen(req->expected_prefix);
    size_t expected = prefix + sizeof(clusterSlotToShardMap) + 2;
    char buf[PROTO_IOBUF_LEN];
    size_t remaining = expected - sdslen(req->response);
    int n = connRead(conn, buf, min(sizeof(buf), remaining));
    if (n <= 0) {
        if (n < 0 && connGetState(conn) == CONN_STATE_CONNECTED) return;
        finishSlotToShardMap(c, "Could not read upstream slot-to-shard map");
        return;
    }
    req->response = sdscatlen(req->response, buf, n);
    size_t len = sdslen(req->response);
    if (memcmp(req->expected_prefix, req->response, min(len, prefix)) ||
        (len == expected && memcmp(req->response + len - 2, "\r\n", 2))) {
        finishSlotToShardMap(c, "Upstream server rejected the slot-to-shard map request or returned an invalid response");
        return;
    }
    if (len != expected) return;

    /* The bulk payload begins at an unaligned address. */
    clusterSlotToShardMap *remote = zmalloc(sizeof(*remote));
    memcpy(remote, req->response + prefix, sizeof(*remote));
    uint32_t count = ntohl(remote->shards);
    for (int i = 0; i < CLUSTER_SLOTS; i++) {
        uint16_t label = ntohs(remote->owners[i]);
        if (label > count || label > CLUSTER_SLOTS) {
            zfree(remote);
            finishSlotToShardMap(c, "Invalid shard owner in upstream slot-to-shard map");
            return;
        }
    }
    clusterSlotToShardMap *local = zmalloc(sizeof(*local));
    clusterGetSlotToShardMap(local);
    replySlotDiff(c, local, remote);
    zfree(local);
    zfree(remote);
    finishSlotToShardMap(c, NULL);
}

static void writeSlotToShardMapRequest(connection *conn) {
    client *c = connGetPrivateData(conn);
    slotToShardMapRequest *req = c->bstate->slot_to_shard_map_request;
    int n = connWrite(conn, req->command + req->sent, sdslen(req->command) - req->sent);
    if (n <= 0) {
        if (n < 0 && connGetState(conn) == CONN_STATE_CONNECTED) return;
        finishSlotToShardMap(c, "Could not send the upstream slot-to-shard map request");
        return;
    }
    req->sent += n;
    if (req->sent == sdslen(req->command)) {
        connSetWriteHandler(conn, NULL);
        if (connSetReadHandler(conn, readSlotToShardMap) != C_OK)
            finishSlotToShardMap(c, "Could not read upstream slot-to-shard map");
    }
}

static void connectedForSlotToShardMap(connection *conn) {
    if (connGetState(conn) != CONN_STATE_CONNECTED || connSetWriteHandler(conn, writeSlotToShardMapRequest) != C_OK)
        finishSlotToShardMap(connGetPrivateData(conn), "Could not connect to the upstream cluster");
}

/* The port-only form connects to an upstream node on the same host. */
static int parseUpstreamEndpoint(client *c, int argc, char **ip, long long *port) {
    *ip = "127.0.0.1";
    if (argc == 4) {
        sds addr_arg = objectGetVal(c->argv[2]);
        struct in6_addr addr;
        if (strlen(addr_arg) != sdslen(addr_arg) ||
            (inet_pton(AF_INET, addr_arg, &addr) != 1 && inet_pton(AF_INET6, addr_arg, &addr) != 1)) {
            addReplyError(c, "Invalid upstream cluster IP address");
            return C_ERR;
        }
        *ip = addr_arg;
    } else if (argc != 3) {
        addReplyErrorArity(c);
        return C_ERR;
    }

    if (getLongLongFromObjectOrReply(c, c->argv[argc - 1], port, "Invalid upstream cluster port") != C_OK)
        return C_ERR;
    if (*port <= 0 || *port > 65535) {
        addReplyError(c, "Upstream cluster port is out of range");
        return C_ERR;
    }
    return C_OK;
}

void clusterSlotDiffCommand(client *c) {
    /* Redact credentials before validating the upstream endpoint. */
    int endpoint_argc = c->argc;
    sds user = NULL, pass = NULL;
    for (int i = 2; i < c->argc; i++) {
        sds token = objectGetVal(c->argv[i]);
        int is_auth = sdslen(token) == 4 && !strcasecmp(token, "auth");
        /* Also protect credentials from callers using the old AUTH2 spelling. */
        if (!is_auth && !(sdslen(token) == 5 && !strcasecmp(token, "auth2"))) continue;
        for (int j = i + 1; j < c->argc; j++) redactClientCommandArgument(c, j);
        if (!is_auth || c->argc - i != 3) {
            addReplyErrorObject(c, shared.syntaxerr);
            return;
        }
        endpoint_argc = i;
        user = objectGetVal(c->argv[i + 1]);
        pass = objectGetVal(c->argv[i + 2]);
        break;
    }
    if (!server.cluster_enabled) {
        addReplyError(c, "This instance has cluster support disabled");
        return;
    }
    char *ip;
    long long port;
    if (parseUpstreamEndpoint(c, endpoint_argc, &ip, &port) != C_OK) return;
    if (!c->conn || c->flag.deny_blocking || isReplicatedClient(c)) {
        addReplyError(c, "SLOTDIFF requires a client that can wait for a remote reply");
        return;
    }
    connection *conn = connCreate(connTypeOfReplication());
    connSetPrivateData(conn, c);
    if (connConnect(conn, ip, port, server.bind_source_addr, server.repl_mptcp, connectedForSlotToShardMap) == C_ERR) {
        connClose(conn);
        addReplyError(c, "Could not connect to the upstream cluster");
        return;
    }
    slotToShardMapRequest *req = zcalloc(sizeof(*req));
    req->conn = conn;
    req->response = sdsempty();
    req->expected_prefix = sdscatprintf(sdsempty(), "%s$%zu\r\n", pass ? "+OK\r\n" : "",
                                        sizeof(clusterSlotToShardMap));
    rio command;
    rioInitWithBuffer(&command, sdsempty());
    if (pass) {
        rioWriteBulkCount(&command, '*', 3);
        rioWriteBulkString(&command, "AUTH", 4);
        rioWriteBulkString(&command, user, sdslen(user));
        rioWriteBulkString(&command, pass, sdslen(pass));
    }
    rioWriteBulkCount(&command, '*', 3);
    rioWriteBulkString(&command, "REPLCONF", 8);
    rioWriteBulkString(&command, "GET-SLOT-LAYOUT", 15);
    rioWriteBulkString(&command, "1", 1);
    req->command = command.io.buffer.ptr;

    initClientBlockingState(c);
    c->bstate->slot_to_shard_map_request = req;
    c->bstate->timeout = mstime() + server.repl_timeout * 1000LL;
    c->flag.pending_command = 0;
    blockClient(c, BLOCKED_SLOTDIFF);
}
