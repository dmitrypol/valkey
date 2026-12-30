/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef CLUSTER_SHARDCOMPARE_H
#define CLUSTER_SHARDCOMPARE_H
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

#endif
