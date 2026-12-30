/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef VALKEY_CLUSTER_SHARDREPLICATE_H
#define VALKEY_CLUSTER_SHARDREPLICATE_H

#include "server.h"
#include "cluster.h"

/* Belongs to the installed dataset, even when the shard is detached. */
typedef struct upstreamReplicationData {
    char shard_id[CLUSTER_NAMELEN];
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long reploff; /* Last applied upstream replication offset. */
} upstreamReplicationData;

typedef struct shardReplicationAttachment {
    char ip[NET_IP_STR_LEN];
    int port; /* Zero when detached. */
    char shard_id[CLUSTER_NAMELEN];
} shardReplicationAttachment;

typedef enum {
    SHARD_ROLE_UNKNOWN,
    SHARD_ROLE_UPSTREAM,
    SHARD_ROLE_DOWNSTREAM
} shardReplicationRole;

typedef struct shardReplicationLocal {
    bool primary;
    shardReplicationRole role;
    const shardReplicationRole *replica_roles; /* One per replica, UNKNOWN until verified. */
    size_t replica_count;
} shardReplicationLocal;

/* Results for the requested endpoint, supplied only after local checks.
 * A missing paired ID means no MATCH for the receiving shard. */
typedef struct shardReplicationUpstream {
    shardReplicationRole role;
    const_sds shard_id;
    bool primary;
    const_sds paired_shard_id;
    bool claimed_by_other_shard; /* Includes pending attachments. */
} shardReplicationUpstream;

typedef enum {
    SHARD_REPL_INVALID_IP,
    SHARD_REPL_INVALID_PORT,
    SHARD_REPL_NOT_PRIMARY,
    SHARD_REPL_NOT_DOWNSTREAM,
    SHARD_REPL_REPLICA_UNVERIFIED,
    SHARD_REPL_NEED_UPSTREAM,
    SHARD_REPL_UPSTREAM_UNVERIFIED,
    SHARD_REPL_NOT_UPSTREAM,
    SHARD_REPL_INVALID_SHARD_ID,
    SHARD_REPL_UPSTREAM_REPLICA,
    SHARD_REPL_NO_MATCH,
    SHARD_REPL_WRONG_SHARD,
    SHARD_REPL_CONFLICT,
    SHARD_REPL_UNCHANGED,
    SHARD_REPL_ATTACH,
    SHARD_REPL_DETACH
} shardReplicationResult;

/* Evaluate the two subcommand arguments against a copy of the current attachment.
 * Pass NULL for upstream before contacting the endpoint. Only ATTACH and DETACH
 * change the copy. The caller must start/stop replication before replying. */
shardReplicationResult clusterShardReplicatePrepare(const_sds ip,
                                                    const_sds port,
                                                    const shardReplicationLocal *local,
                                                    const shardReplicationUpstream *upstream,
                                                    shardReplicationAttachment *attachment);

void clusterCommandShardReplicate(client *c);
void clusterDebugShardReplicate(client *c);
void clusterShardReplicateCleanup(client *c);
void clusterShardReplicationCron(void);
sds clusterShardReplicationInfo(sds info);
bool clusterShardReplicationDownstream(void);
const shardReplicationAttachment *clusterShardAttachment(void);
void clusterShardReplicationReset(void);
void clusterShardRecordApplied(client *primary);
int replicationStartShardStream(const char *ip, int port);

#endif
