/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "cluster.h"
#include "rio.h"

#include <arpa/inet.h>

static_assert(sizeof(clusterSlotTopology) == sizeof(uint32_t) + CLUSTER_SLOTS * sizeof(uint16_t),
              "The slot topology wire format must have no padding");

/* REPLCONF GET-SLOT-LAYOUT 1 returns a fixed-size RESP bulk string. The
 * diagnostic connection is independent of the active replication link. */
typedef struct slotTopologyRequest {
    connection *conn;
    sds command;
    size_t sent;
    sds expected_prefix;
    sds response;
} slotTopologyRequest;

void clusterReplySlotTopology(client *c) {
    clusterSlotTopology *topology = zmalloc(sizeof(*topology));
    clusterGetSlotTopology(topology);
    addReplyBulkCBuffer(c, topology, sizeof(*topology));
    zfree(topology);
}

static void addReplyShardLabel(client *c, uint16_t owner) {
    if (owner)
        addReplyBulkSds(c, sdscatprintf(sdsempty(), "shard-%u", ntohs(owner)));
    else
        addReplyNull(c);
}

static void replyTopologyComparison(client *c, const clusterSlotTopology *local, const clusterSlotTopology *remote) {
    uint32_t local_count = ntohl(local->shards), remote_count = ntohl(remote->shards);
    addReplyMapLen(c, 4);
    addReplyBulkCString(c, "shard_counts");
    addReplyMapLen(c, 2);
    addReplyBulkCString(c, "cluster1");
    addReplyLongLong(c, local_count);
    addReplyBulkCString(c, "cluster2");
    addReplyLongLong(c, remote_count);
    addReplyBulkCString(c, "mismatches");
    if (local_count != remote_count) {
        addReplyArrayLen(c, 1);
        addReplyMapLen(c, 2);
        addReplyBulkCString(c, "type");
        addReplyBulkCString(c, "SHARD_COUNT_MISMATCH");
        addReplyBulkCString(c, "message");
        addReplyBulkSds(c, sdscatprintf(sdsempty(), "Cluster 1 has %u shards and Cluster 2 has %u. "
                                                    "CCR requires one-to-one shard pairing.",
                                        local_count, remote_count));
        addReplyBulkCString(c, "mismatched_slots");
        addReplyNull(c);
        addReplyBulkCString(c, "status");
        addReplyBulkCString(c, "MISMATCH");
        return;
    }

    int ranges = 0, slots = 0;
    void *length = addReplyDeferredLen(c);
    for (int i = 0; i < CLUSTER_SLOTS;) {
        int first = i++;
        uint16_t a = local->owners[first], b = remote->owners[first];
        if (a && a == b) continue;
        while (i < CLUSTER_SLOTS && local->owners[i] == a && remote->owners[i] == b) i++;
        ranges++;
        slots += i - first;
        addReplyMapLen(c, 5);
        addReplyBulkCString(c, "first_slot");
        addReplyLongLong(c, first);
        addReplyBulkCString(c, "last_slot");
        addReplyLongLong(c, i - 1);
        addReplyBulkCString(c, "cluster1_owner");
        addReplyShardLabel(c, a);
        addReplyBulkCString(c, "cluster2_owner");
        addReplyShardLabel(c, b);
        addReplyBulkCString(c, "expected_cluster2_owner");
        addReplyShardLabel(c, a);
    }
    setDeferredArrayLen(c, length, ranges);
    addReplyBulkCString(c, "mismatched_slots");
    addReplyLongLong(c, slots);
    addReplyBulkCString(c, "status");
    addReplyBulkCString(c, slots ? "MISMATCH" : "ALIGNED");
}

/* Called by unblockClient, including on timeout, external unblock or disconnect. */
void clusterCancelSlotTopology(client *c) {
    slotTopologyRequest *req = c->bstate->slot_topology_request;
    connClose(req->conn);
    sdsfree(req->command);
    sdsfree(req->response);
    sdsfree(req->expected_prefix);
    zfree(req);
    c->bstate->slot_topology_request = NULL;
}

static void finishSlotTopology(client *c, const char *error) {
    if (error) addReplyError(c, error);
    updateStatsOnUnblock(c, 0, 0, error ? ERROR_COMMAND_FAILED : 0);
    unblockClient(c, 1);
}

static void readSlotTopology(connection *conn) {
    client *c = connGetPrivateData(conn);
    slotTopologyRequest *req = c->bstate->slot_topology_request;
    size_t prefix = sdslen(req->expected_prefix);
    size_t expected = prefix + sizeof(clusterSlotTopology) + 2;
    char buf[PROTO_IOBUF_LEN];
    size_t remaining = expected - sdslen(req->response);
    int n = connRead(conn, buf, min(sizeof(buf), remaining));
    if (n <= 0) {
        if (n < 0 && connGetState(conn) == CONN_STATE_CONNECTED) return;
        finishSlotTopology(c, "Could not read remote slot topology");
        return;
    }
    req->response = sdscatlen(req->response, buf, n);
    size_t len = sdslen(req->response);
    if (memcmp(req->expected_prefix, req->response, min(len, prefix)) ||
        (len == expected && memcmp(req->response + len - 2, "\r\n", 2))) {
        finishSlotTopology(c, "Remote server rejected the slot topology request or returned an invalid response");
        return;
    }
    if (len != expected) return;

    /* The bulk payload begins at an unaligned address. */
    clusterSlotTopology *remote = zmalloc(sizeof(*remote));
    memcpy(remote, req->response + prefix, sizeof(*remote));
    uint32_t count = ntohl(remote->shards);
    for (int i = 0; i < CLUSTER_SLOTS; i++) {
        uint16_t label = ntohs(remote->owners[i]);
        if (label > count || label > CLUSTER_SLOTS) {
            zfree(remote);
            finishSlotTopology(c, "Invalid shard owner in remote slot topology");
            return;
        }
    }
    clusterSlotTopology *local = zmalloc(sizeof(*local));
    clusterGetSlotTopology(local);
    replyTopologyComparison(c, local, remote);
    zfree(local);
    zfree(remote);
    finishSlotTopology(c, NULL);
}

static void writeSlotTopologyRequest(connection *conn) {
    client *c = connGetPrivateData(conn);
    slotTopologyRequest *req = c->bstate->slot_topology_request;
    int n = connWrite(conn, req->command + req->sent, sdslen(req->command) - req->sent);
    if (n <= 0) {
        if (n < 0 && connGetState(conn) == CONN_STATE_CONNECTED) return;
        finishSlotTopology(c, "Could not send the remote slot topology request");
        return;
    }
    req->sent += n;
    if (req->sent == sdslen(req->command)) {
        connSetWriteHandler(conn, NULL);
        if (connSetReadHandler(conn, readSlotTopology) != C_OK)
            finishSlotTopology(c, "Could not read remote slot topology");
    }
}

static void connectedForSlotTopology(connection *conn) {
    if (connGetState(conn) != CONN_STATE_CONNECTED || connSetWriteHandler(conn, writeSlotTopologyRequest) != C_OK)
        finishSlotTopology(connGetPrivateData(conn), "Could not connect to the remote cluster");
}

void clusterSlotTopologyCommand(client *c) {
    /* Redact every credential, including on syntax errors (MONITOR/commandlog). */
    int endpoint_argc = c->argc;
    sds user = NULL, pass = NULL;
    bool syntax_error = false;
    for (int i = 2; i < c->argc; i++) {
        bool auth2 = !strcasecmp(objectGetVal(c->argv[i]), "auth2");
        if (!auth2 && strcasecmp(objectGetVal(c->argv[i]), "auth")) continue;
        if (endpoint_argc != c->argc || c->argc - i != (auth2 ? 3 : 2)) syntax_error = true;
        endpoint_argc = i;
        if (auth2 && i + 1 < c->argc) {
            redactClientCommandArgument(c, ++i);
            user = objectGetVal(c->argv[i]);
        }
        if (i + 1 < c->argc) {
            redactClientCommandArgument(c, ++i);
            pass = objectGetVal(c->argv[i]);
        }
    }
    if (syntax_error) {
        addReplyErrorObject(c, shared.syntaxerr);
        return;
    }
    if (!server.cluster_enabled) {
        addReplyError(c, "This instance has cluster support disabled");
        return;
    }
    char *ip;
    long long port;
    if (clusterParsePrimaryEndpoint(c, endpoint_argc, &ip, &port) != C_OK) return;
    if (!c->conn || c->flag.deny_blocking || isReplicatedClient(c)) {
        addReplyError(c, "SLOTTOPOLOGY requires a client that can wait for a remote reply");
        return;
    }
    connection *conn = connCreate(connTypeOfReplication());
    connSetPrivateData(conn, c);
    if (connConnect(conn, ip, port, server.bind_source_addr, server.repl_mptcp, connectedForSlotTopology) == C_ERR) {
        connClose(conn);
        addReplyError(c, "Could not connect to the remote cluster");
        return;
    }
    slotTopologyRequest *req = zcalloc(sizeof(*req));
    req->conn = conn;
    req->response = sdsempty();
    req->expected_prefix = sdscatprintf(sdsempty(), "%s$%zu\r\n", pass ? "+OK\r\n" : "",
                                        sizeof(clusterSlotTopology));
    rio command;
    rioInitWithBuffer(&command, sdsempty());
    if (pass) {
        rioWriteBulkCount(&command, '*', user ? 3 : 2);
        rioWriteBulkString(&command, "AUTH", 4);
        if (user) rioWriteBulkString(&command, user, sdslen(user));
        rioWriteBulkString(&command, pass, sdslen(pass));
    }
    rioWriteBulkCount(&command, '*', 3);
    rioWriteBulkString(&command, "REPLCONF", 8);
    rioWriteBulkString(&command, "GET-SLOT-LAYOUT", 15);
    rioWriteBulkString(&command, "1", 1);
    req->command = command.io.buffer.ptr;

    initClientBlockingState(c);
    c->bstate->slot_topology_request = req;
    c->bstate->timeout = mstime() + server.repl_timeout * 1000LL;
    c->flag.pending_command = 0;
    blockClient(c, BLOCKED_SLOT_TOPOLOGY);
}
