/*
 * Copyright Valkey Contributors.
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Node-local cross-cluster replication reporting for CLUSTER INFO [CCR]. */
#include "server.h"
#include "cluster.h"

typedef struct {
    const char *shard_id;
    const char *node_id;
    const char *ip;
    int port;
    const char *state;
    long long offset;
    int lag;
} ccrDownstreamPrimary;

typedef struct {
    const char *replid;
    const char *replid2;
    long long offset;
    long long second_offset;
    const replBacklog *backlog;
    long long backlog_size;
} ccrUpstreamInfo;

typedef struct {
    const char *node_id;
    const char *role;
    const char *ip;
    int port;
} ccrUpstreamNode;

typedef struct {
    const char *shard_id;
    const ccrUpstreamNode *nodes;
    int node_count;
    long long upstream_topology_age_seconds; /* -1 until this primary verifies the upstream topology. */
    const char *upstream_primary_id;
    long long down_since_seconds;
    const char *replid;
    long long read_offset;
    long long applied_offset;
    long long last_sync_ms;
    bool syncing;
    long long total_bytes;
    long long read_bytes;
    int last_io_seconds_ago;
} ccrDownstreamInfo;

/* Temporary, node-local reporting inputs. Never install fake clients or
 * change the node's configured role, replication history or membership. */
typedef struct {
    const char *name;
    int role;
    const ccrUpstreamInfo *upstream;
    const ccrDownstreamPrimary *downstreams;
    int downstream_count;
    const ccrDownstreamInfo *downstream;
} ccrDebugScenario;

static const ccrDebugScenario *debugCcrScenario;

void clusterDebugCcrInfo(client *c) {
    if (!server.cluster_enabled) {
        addReplyError(c, "This instance has cluster support disabled");
        return;
    }
    if (c->argc == 3 && !strcasecmp(objectGetVal(c->argv[2]), "clear")) {
        debugCcrScenario = NULL;
        addReply(c, shared.ok);
        return;
    }
    if (c->argc != 4 || strcasecmp(objectGetVal(c->argv[2]), "set")) {
        addReplySubcommandSyntaxError(c);
        return;
    }

    static const char replid[] = "6f03000000000000000000000000000000000000";
    static const char shard_id[] = "ab70000000000000000000000000000000000000";
    static const char primary_id[] = "a010000000000000000000000000000000000000";
    static const ccrUpstreamNode nodes[] = {
        {primary_id, "primary", "2001:db8::10", 6379},
        {"a011000000000000000000000000000000000000", "replica", "2001:db8::11", 6379}};
    static const ccrDownstreamPrimary peers[] = {
        {"d41a000000000000000000000000000000000000", "d101000000000000000000000000000000000000",
         "2001:db8:1::10", 6379, "online", 9100, 1},
        {"e72c000000000000000000000000000000000000", "e201000000000000000000000000000000000000",
         "2001:db8:2::10", 6379, "online", 8750, 2}};
    static const replBacklog backlog = {.offset = 8001, .histlen = 1200};
    static const ccrUpstreamInfo upstream = {
        .replid = replid,
        .replid2 = "4ac1000000000000000000000000000000000000",
        .offset = 9200,
        .second_offset = 8801,
        .backlog = &backlog,
        .backlog_size = 1048576};
    static const ccrDownstreamInfo streaming = {
        .shard_id = shard_id,
        .nodes = nodes,
        .node_count = 2,
        .upstream_topology_age_seconds = 0,
        .upstream_primary_id = primary_id,
        .replid = replid,
        .read_offset = 9180,
        .applied_offset = 9100,
        .last_sync_ms = 1240};
    static const ccrDownstreamInfo disconnected = {
        .shard_id = shard_id,
        .nodes = nodes,
        .node_count = 2,
        .upstream_topology_age_seconds = 12,
        .down_since_seconds = 3,
        .replid = replid,
        .read_offset = 9180,
        .applied_offset = 9100,
        .last_sync_ms = 1240};
    static const ccrDownstreamInfo syncing = {
        .shard_id = shard_id,
        .nodes = nodes,
        .node_count = 2,
        .upstream_topology_age_seconds = -1,
        .down_since_seconds = -1,
        .last_sync_ms = -1,
        .syncing = true,
        .total_bytes = 1048576,
        .read_bytes = 262144};
    static const ccrDebugScenario scenarios[] = {
        {"upstream-two-downstreams", CLUSTER_CCR_ROLE_UPSTREAM, &upstream, peers, 2, NULL},
        {"upstream-one-downstream", CLUSTER_CCR_ROLE_UPSTREAM, &upstream, peers, 1, NULL},
        {"downstream-streaming", CLUSTER_CCR_ROLE_DOWNSTREAM, .downstream = &streaming},
        {"downstream-disconnected", CLUSTER_CCR_ROLE_DOWNSTREAM, .downstream = &disconnected},
        {"downstream-syncing", CLUSTER_CCR_ROLE_DOWNSTREAM, .downstream = &syncing},
        {"downstream-unattached", CLUSTER_CCR_ROLE_DOWNSTREAM, .downstream = NULL}};

    for (size_t i = 0; i < sizeof(scenarios) / sizeof(scenarios[0]); i++) {
        if (!strcasecmp(objectGetVal(c->argv[3]), scenarios[i].name)) {
            debugCcrScenario = &scenarios[i];
            addReply(c, shared.ok);
            return;
        }
    }
    addReplyError(c, "unknown CCR-INFO scenario. Try DEBUG HELP.");
}

static sds appendCcrUpstreamInfo(sds info, const ccrUpstreamInfo *upstream, const ccrDownstreamPrimary *downstreams, int downstream_count) {
    const replBacklog *backlog = upstream->backlog;
    info = sdscatprintf(info,
                        "upstream_replid:%s\r\n"
                        "upstream_replid2:%s\r\n"
                        "upstream_repl_offset:%lld\r\n"
                        "upstream_second_repl_offset:%lld\r\n"
                        "repl_backlog_active:%d\r\n"
                        "repl_backlog_size:%lld\r\n"
                        "repl_backlog_first_byte_offset:%lld\r\n"
                        "repl_backlog_histlen:%lld\r\n"
                        "connected_downstreams:%d\r\n",
                        upstream->replid, upstream->replid2, upstream->offset, upstream->second_offset,
                        backlog != NULL, upstream->backlog_size, backlog ? backlog->offset : 0,
                        backlog ? backlog->histlen : 0, downstream_count);
    for (int i = 0; i < downstream_count; i++) {
        const ccrDownstreamPrimary *peer = &downstreams[i];
        info = sdscatprintf(info, "downstream%d:shard_id=%s,node_id=%s,ip=%s,port=%d,state=%s,offset=%lld,lag=%d\r\n",
                            i, peer->shard_id, peer->node_id, peer->ip, peer->port, peer->state, peer->offset, peer->lag);
    }
    return info;
}

static sds appendCcrDownstreamInfo(sds info, const ccrDownstreamInfo *downstream, bool primary) {
    info = sdscatprintf(info, "upstream_shard_id:%s\r\n", downstream->shard_id);
    if (primary) {
        if (downstream->upstream_primary_id) {
            info = sdscatprintf(info, "upstream_link_status:up\r\nupstream_source_node_id:%s\r\n", downstream->upstream_primary_id);
        } else {
            info = sdscatprintf(info, "upstream_link_status:down\r\nupstream_link_down_since_seconds:%lld\r\n",
                                downstream->down_since_seconds);
        }
        /* Match INFO REPLICATION when neither live nor cached history exists. */
        if (downstream->replid) info = sdscatprintf(info, "upstream_replid:%s\r\n", downstream->replid);
        info = sdscatprintf(info,
                            "downstream_read_repl_offset:%lld\r\n"
                            "downstream_applied_repl_offset:%lld\r\n"
                            "last_successful_sync_duration_ms:%lld\r\n"
                            "upstream_sync_in_progress:%d\r\n",
                            downstream->replid ? downstream->read_offset : 1LL,
                            downstream->replid ? downstream->applied_offset : 1LL,
                            downstream->last_sync_ms, downstream->syncing);
        if (downstream->syncing) {
            double perc = downstream->total_bytes ? 100.0 * downstream->read_bytes / downstream->total_bytes : 0;
            info = sdscatprintf(info,
                                "upstream_sync_total_bytes:%lld\r\n"
                                "upstream_sync_read_bytes:%lld\r\n"
                                "upstream_sync_left_bytes:%lld\r\n"
                                "upstream_sync_perc:%.2f\r\n"
                                "upstream_sync_last_io_seconds_ago:%d\r\n",
                                downstream->total_bytes, downstream->read_bytes, downstream->total_bytes - downstream->read_bytes,
                                perc, downstream->last_io_seconds_ago);
        }
        info = sdscatprintf(info, "upstream_topology_age_seconds:%lld\r\n", downstream->upstream_topology_age_seconds);
    }
    info = sdscatprintf(info, "upstream_node_count:%d\r\n", downstream->node_count);
    for (int i = 0; i < downstream->node_count; i++) {
        const ccrUpstreamNode *peer = &downstream->nodes[i];
        info = sdscatprintf(info, "upstream_node%d:node_id=%s,role=%s,ip=%s,port=%d\r\n",
                            i, peer->node_id, peer->role, peer->ip, peer->port);
    }
    return info;
}

sds genClusterCcrInfoString(sds info) {
    clusterNode *node = getMyClusterNode();
    int role = debugCcrScenario ? debugCcrScenario->role : server.cluster_ccr_role;
    bool is_downstream = role == CLUSTER_CCR_ROLE_DOWNSTREAM;
    bool primary = clusterNodeIsPrimary(node);
    info = sdscatprintf(info, "# CCR\r\nrole:%s\r\nlocal_shard_id:%.*s\r\n",
                        is_downstream ? "downstream" : "upstream", CLUSTER_NAMELEN, clusterNodeGetShardId(node));

    if (is_downstream) {
        if (debugCcrScenario && debugCcrScenario->downstream)
            info = appendCcrDownstreamInfo(info, debugCcrScenario->downstream, primary);
    } else if (primary) {
        if (debugCcrScenario)
            return appendCcrUpstreamInfo(info, debugCcrScenario->upstream, debugCcrScenario->downstreams,
                                         debugCcrScenario->downstream_count);
        ccrUpstreamInfo upstream = {
            .replid = server.replid,
            .replid2 = server.replid2,
            .offset = server.primary_repl_offset,
            .second_offset = server.second_replid_offset,
            .backlog = server.repl_backlog,
            .backlog_size = server.repl_backlog_size,
        };
        return appendCcrUpstreamInfo(info, &upstream, NULL, 0);
    }
    return sdscat(info, "connected_downstreams:0\r\n");
}
