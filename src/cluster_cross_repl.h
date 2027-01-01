/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef VALKEY_CLUSTER_CROSS_REPL_H
#define VALKEY_CLUSTER_CROSS_REPL_H

#include "server.h"
#include "cluster.h"

#define SHARD_COMPARE_DEFAULT_TIMEOUT 5000

struct valkeyReply;
typedef struct shardCompareRequest shardCompareRequest;

typedef struct shardMapEntry {
    char id[CLUSTER_NAMELEN];
    int slot_count;
    char primary_ip[NET_IP_STR_LEN];
    int primary_port;
    int primary_tls_port;
    struct shardMapEntry *partner;
} shardMapEntry;

typedef struct shardSlotMap {
    int shard_count;
    shardMapEntry *shards;
    shardMapEntry **ordered;
    shardMapEntry *owner[CLUSTER_SLOTS];
} shardSlotMap;

typedef struct slotMigrationRange {
    shardMapEntry *source, *target;
    int start, end;
} slotMigrationRange;

typedef struct slotMigrationPlan {
    int range_count;
    slotMigrationRange *slot_ranges;
} slotMigrationPlan;

typedef struct shardCompareOptions {
    sds host;
    int port;
    sds user, password;
    mstime_t deadline;
} shardCompareOptions;

typedef void shardCompareCallback(client *c, const char *error, struct valkeyReply *reply);

shardSlotMap *buildLocalShardSlotMap(void);
shardSlotMap *createShardSlotMap(int shard_count);
void freeShardSlotMap(shardSlotMap *map);
const char *assignSlotRangeToShard(shardSlotMap *map, int shard_index, long long start, long long end);
int countMismatchedSlots(const slotMigrationPlan *plan);
sds compareShardSlotMaps(shardSlotMap *local, shardSlotMap *remote, slotMigrationPlan *plan);

const char *parseShardCompareOptions(robj **argv, int argc, mstime_t now, shardCompareOptions *opts);
const char *parseClusterShardsReply(struct valkeyReply *reply, shardSlotMap **result);

shardCompareRequest *createShardCompareRequest(client *c, connection *conn, const shardCompareOptions *opts, shardCompareCallback *on_complete, mstime_t (*clock_ms)(void));
void onShardCompareConnected(connection *conn);
void handleShardCompareTimeout(client *c);
void cleanupShardCompareRequest(client *c);

/* Belongs to the installed dataset, even when the shard is detached. */
typedef struct upstreamReplicationData {
    char shard_id[CLUSTER_NAMELEN];
    char replid[CONFIG_RUN_ID_SIZE + 1];
    int dbid;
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
void clusterShardReplicateCleanup(client *c);
void clusterShardReplicationCron(void);
sds clusterShardReplicationInfo(sds info);
bool clusterShardHasUpstream(void);
const shardReplicationAttachment *clusterShardAttachment(void);
void clusterShardReplicationReset(void);
void clusterShardRecordApplied(client *primary);
int clusterShardReceivePosition(client *primary, const_sds position);
void clusterShardPreparePromotion(void);
const upstreamReplicationData *clusterShardTakePromotionPosition(void);
void replicationSwitchShardStream(const char *ip, int port);
int replicationStartShardStream(const char *ip, int port);

#endif
