/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"
#define _Static_assert static_assert
extern "C" {
#include "cluster_cross_repl.h"
}
#undef _Static_assert
#include "fake_connection.hpp"

/* --- Slot map validation, shard pairing, migration plans, and options -- */

/* Create one shard per label by repeating the label character to form its shard ID.  Return the map. */
static shardSlotMap *createTestShardSlotMap(const char *shard_labels) {
    shardSlotMap *map = createShardSlotMap(strlen(shard_labels));
    for (int i = 0; i < map->shard_count; i++) memset(map->shards[i].id, shard_labels[i], CLUSTER_NAMELEN);
    return map;
}

static void applyAndVerifySlotMigrationPlan(shardSlotMap *local, shardSlotMap *remote, slotMigrationPlan *plan) {
    int slots_reassigned = 0;
    for (int i = 0; i < plan->range_count; i++) {
        slotMigrationRange *range = &plan->slot_ranges[i];
        for (int slot = range->start; slot <= range->end; slot++) {
            ASSERT_EQ(local->owner[slot], range->source);
            ASSERT_EQ(remote->owner[slot]->partner, range->target);
            local->owner[slot] = range->target;
            slots_reassigned++;
        }
    }
    ASSERT_EQ(slots_reassigned, countMismatchedSlots(plan));
    zfree(plan->slot_ranges);
    ASSERT_EQ(nullptr, compareShardSlotMaps(local, remote, plan));
    EXPECT_EQ(0, countMismatchedSlots(plan));
    EXPECT_EQ(0, plan->range_count);
    EXPECT_EQ(nullptr, plan->slot_ranges);
    freeShardSlotMap(local);
    freeShardSlotMap(remote);
}

TEST(ShardCompare, CountsSingleSlotRangesAtBothSlotBoundaries) {
    slotMigrationRange ranges[] = {
        {nullptr, nullptr, 0, 0},
        {nullptr, nullptr, CLUSTER_SLOTS - 1, CLUSTER_SLOTS - 1},
    };
    slotMigrationPlan plan = {2, ranges};
    EXPECT_EQ(2, countMismatchedSlots(&plan));
}

TEST(ShardCompare, MergesAdjacentMigrationRangesAndPreservesGaps) {
    shardSlotMap *local = createTestShardSlotMap("bac");
    shardSlotMap *remote = createTestShardSlotMap("fde");
    assignSlotRangeToShard(local, 1, 0, 5460);
    assignSlotRangeToShard(local, 0, 5461, 10922);
    assignSlotRangeToShard(local, 2, 10923, 16383);
    assignSlotRangeToShard(remote, 1, 0, 5460);
    assignSlotRangeToShard(remote, 1, 8192, 8192);
    assignSlotRangeToShard(remote, 1, 8193, 8199);
    assignSlotRangeToShard(remote, 1, 9000, 9003);
    assignSlotRangeToShard(remote, 2, 5461, 8191);
    assignSlotRangeToShard(remote, 2, 8200, 8999);
    assignSlotRangeToShard(remote, 2, 9004, 10922);
    assignSlotRangeToShard(remote, 0, 10923, 16383);
    slotMigrationPlan plan;
    ASSERT_EQ(nullptr, compareShardSlotMaps(local, remote, &plan));
    ASSERT_EQ(2, plan.range_count);
    EXPECT_EQ(12, countMismatchedSlots(&plan));
    EXPECT_EQ(8192, plan.slot_ranges[0].start);
    EXPECT_EQ(8199, plan.slot_ranges[0].end);
    EXPECT_EQ(9000, plan.slot_ranges[1].start);
    EXPECT_EQ(9003, plan.slot_ranges[1].end);
    EXPECT_EQ('b', plan.slot_ranges[0].source->id[0]);
    EXPECT_EQ('a', plan.slot_ranges[0].target->id[0]);
    applyAndVerifySlotMigrationPlan(local, remote, &plan);
}

TEST(ShardCompare, PairsShardsBySlotOverlapEvenWhenIdOrderDiffers) {
    shardSlotMap *local = createTestShardSlotMap("ab");
    shardSlotMap *remote = createTestShardSlotMap("ef");
    assignSlotRangeToShard(local, 0, 0, 8191);
    assignSlotRangeToShard(local, 1, 8192, 16383);
    assignSlotRangeToShard(remote, 0, 8191, 16383);
    assignSlotRangeToShard(remote, 1, 0, 8190);

    slotMigrationPlan plan;
    ASSERT_EQ(nullptr, compareShardSlotMaps(local, remote, &plan));
    EXPECT_EQ(&remote->shards[1], local->shards[0].partner);
    EXPECT_EQ(&remote->shards[0], local->shards[1].partner);
    ASSERT_EQ(1, plan.range_count);
    ASSERT_NE(nullptr, plan.slot_ranges);
    EXPECT_EQ(1, countMismatchedSlots(&plan));
    EXPECT_EQ(8191, plan.slot_ranges[0].start);
    EXPECT_EQ(8191, plan.slot_ranges[0].end);
    EXPECT_EQ(&local->shards[0], plan.slot_ranges[0].source);
    EXPECT_EQ(&local->shards[1], plan.slot_ranges[0].target);
    applyAndVerifySlotMigrationPlan(local, remote, &plan);
}

TEST(ShardCompare, BreaksOverlapTiesAndPairsEmptyShardsById) {
    shardSlotMap *local = createTestShardSlotMap("dcba");
    shardSlotMap *remote = createTestShardSlotMap("efgh");
    assignSlotRangeToShard(local, 2, 0, 8191);
    assignSlotRangeToShard(local, 3, 8192, 16383);
    assignSlotRangeToShard(remote, 1, 0, 4095);
    assignSlotRangeToShard(remote, 0, 4096, 12287);
    assignSlotRangeToShard(remote, 1, 12288, 16383);
    slotMigrationPlan plan;
    ASSERT_EQ(nullptr, compareShardSlotMaps(local, remote, &plan));
    for (int i = 0; i < 4; i++) {
        EXPECT_EQ('a' + i, local->ordered[i]->id[0]);
        EXPECT_EQ('e' + i, local->ordered[i]->partner->id[0]);
    }
    ASSERT_EQ(2, plan.range_count);
    EXPECT_EQ(8192, countMismatchedSlots(&plan));
    EXPECT_EQ(12288, plan.slot_ranges[0].start);
    EXPECT_EQ(4096, plan.slot_ranges[1].start);
    applyAndVerifySlotMigrationPlan(local, remote, &plan);
}

TEST(ShardCompare, RejectsInvalidSlotMapsEvenWhenShardCountsDiffer) {
    shardSlotMap *local = createTestShardSlotMap("a");
    shardSlotMap *remote = createTestShardSlotMap("bc");
    slotMigrationPlan plan;
    EXPECT_NE(nullptr, assignSlotRangeToShard(local, 0, -1, 1));
    EXPECT_NE(nullptr, assignSlotRangeToShard(local, 0, 2, 1));
    EXPECT_NE(nullptr, assignSlotRangeToShard(local, 0, 0, 16384));
    assignSlotRangeToShard(local, 0, 1, 16383);
    EXPECT_NE(nullptr, assignSlotRangeToShard(local, 0, 1, 2));
    sds err = compareShardSlotMaps(local, remote, &plan);
    EXPECT_STREQ("Incomplete local slot map: slot 0 has no owner", err);
    sdsfree(err);
    assignSlotRangeToShard(local, 0, 0, 0);
    err = compareShardSlotMaps(local, remote, &plan);
    EXPECT_STREQ("Incomplete remote slot map: slot 0 has no owner", err);
    sdsfree(err);
    assignSlotRangeToShard(remote, 0, 0, 16383);
    ASSERT_EQ(nullptr, compareShardSlotMaps(local, remote, &plan));
    EXPECT_EQ(nullptr, local->ordered[0]->partner);
    EXPECT_EQ(nullptr, plan.slot_ranges);
    freeShardSlotMap(local);
    freeShardSlotMap(remote);
}

TEST(ShardCompare, ParsesRemoteEndpointAndValidatesAuthAndTimeout) {
    const char *args[] = {"::1", "6379", "AUTH", "user", "password", "TIMEOUT", "1", "TIMEOUT", "2"};
    robj *argv[9];
    for (int i = 0; i < 9; i++) argv[i] = createStringObject(args[i], strlen(args[i]));
    shardCompareOptions opts;
    ASSERT_EQ(nullptr, parseShardCompareOptions(argv, 2, 100, &opts));
    EXPECT_EQ(5100, opts.deadline);
    EXPECT_EQ(nullptr, opts.user);
    ASSERT_EQ(nullptr, parseShardCompareOptions(argv, 7, 100, &opts));
    EXPECT_EQ(101, opts.deadline);
    EXPECT_STREQ("::1", opts.host);
    EXPECT_EQ(6379, opts.port);
    EXPECT_STREQ("user", opts.user);
    EXPECT_STREQ("password", opts.password);
    EXPECT_NE(nullptr, parseShardCompareOptions(argv, 9, 100, &opts));
    EXPECT_NE(nullptr, parseShardCompareOptions(argv, 7, LLONG_MAX, &opts));
    EXPECT_NE(nullptr, parseShardCompareOptions(argv, 4, 100, &opts));
    for (int i = 0; i < 9; i++) decrRefCount(argv[i]);
}

/* --- Remote replies, failures, and timeouts with a fake connection ----- */

static mstime_t test_time_ms;
static mstime_t getTestTimeMs() {
    return test_time_ms;
}
static int completion_count;
static const char *completion_error;
static shardSlotMap *remote_slot_map;

static void recordRequestCompletion(client *fake_client, const char *error, valkeyReply *reply) {
    completion_count++;
    completion_error = error;
    if (reply) completion_error = parseClusterShardsReply(reply, &remote_slot_map);
    cleanupShardCompareRequest(fake_client);
    EXPECT_EQ(nullptr, fake_client->bstate->shard_request);
    freeClientBlockingState(fake_client);
    zfree(fake_client);
}

static fakeConnection *startTestRequest(bool auth) {
    fakeConnection *fake_conn = connCreateFake(512);
    fake_conn->conn.state = CONN_STATE_CONNECTED;
    shardCompareOptions opts = {};
    test_time_ms = 100;
    opts.deadline = 110;
    if (auth) {
        opts.user = sdsnew("u");
        opts.password = sdsnew("p");
    }
    completion_count = 0;
    completion_error = nullptr;
    remote_slot_map = nullptr;
    client *fake_client = (client *)zcalloc(sizeof(client));
    initClientBlockingState(fake_client);
    fake_client->bstate->shard_request =
        createShardCompareRequest(fake_client, &fake_conn->conn, &opts, recordRequestCompletion, getTestTimeMs);
    sdsfree(opts.user);
    sdsfree(opts.password);
    return fake_conn;
}

/* Load reply bytes into the fake connection and invoke the real read handler. */
static void simulateRemoteReply(fakeConnection *fake_conn, const char *data) {
    fakeConnSetReadData(fake_conn, data, strlen(data));
    ASSERT_NE(nullptr, fake_conn->conn.read_handler);
    fake_conn->conn.read_handler(&fake_conn->conn);
}

TEST(ShardCompare, UsesOneDeadlineAndIgnoresCallbacksAfterTimeout) {
    for (int timeout_phase = 0; timeout_phase < 3; timeout_phase++) {
        fakeConnection *fake_conn = startTestRequest(true);
        ConnectionCallbackFunc late = onShardCompareConnected;
        if (timeout_phase > 0) {
            test_time_ms = 104;
            onShardCompareConnected(&fake_conn->conn);
            fake_conn->conn.write_handler(&fake_conn->conn);
            const char *auth = "*3\r\n$4\r\nAUTH\r\n$1\r\nu\r\n$1\r\np\r\n";
            ASSERT_EQ(strlen(auth), fake_conn->written);
            EXPECT_EQ(0, memcmp(fake_conn->buffer, auth, fake_conn->written));
            if (timeout_phase == 2) {
                test_time_ms = 108;
                simulateRemoteReply(fake_conn, "+OK\r\n");
                fake_conn->conn.write_handler(&fake_conn->conn);
                EXPECT_GT(fake_conn->written, strlen(auth));
                simulateRemoteReply(fake_conn, "*1\r\n*6\r\n");
            }
            late = fake_conn->conn.read_handler;
        }
        ASSERT_EQ(0, completion_count);
        test_time_ms = 110;
        late(&fake_conn->conn);
        EXPECT_STREQ("timed out", completion_error);
        late(&fake_conn->conn);
        EXPECT_EQ(1, completion_count);
        EXPECT_EQ(1, fake_conn->close_calls);
        connFreeFake(fake_conn);
    }
}

TEST(ShardCompare, ClosesOnceOnConnectAuthOrClusterShardsFailure) {
    for (int failure_phase = 0; failure_phase < 3; failure_phase++) {
        fakeConnection *fake_conn = startTestRequest(failure_phase == 1);
        if (!failure_phase) fake_conn->conn.state = CONN_STATE_ERROR;
        onShardCompareConnected(&fake_conn->conn);
        if (failure_phase) {
            fake_conn->conn.write_handler(&fake_conn->conn);
            simulateRemoteReply(fake_conn, failure_phase == 1 ? "-WRONGPASS bad credentials\r\n" : "-NOPERM denied\r\n");
        }
        EXPECT_STREQ(failure_phase ? "rejected" : "failed", completion_error);
        EXPECT_EQ(1, completion_count);
        EXPECT_EQ(1, fake_conn->close_calls);
        connFreeFake(fake_conn);
    }
}

TEST(ShardCompare, ParsesInclusiveSlotRangesAndRejectsMalformedRanges) {
    const char *ranges[] = {
        "*4\r\n:0\r\n:0\r\n:1\r\n:16383\r\n", /* Valid adjacent ranges [0, 0] and [1, 16383]. */
        "*1\r\n:0\r\n",                       /* Missing end slot. */
        "*2\r\n:1\r\n:0\r\n",                 /* Start slot exceeds end slot. */
        "*2\r\n:0\r\n:16384\r\n",             /* Slot 16384 is out of bounds. */
        "*4\r\n:0\r\n:1\r\n:1\r\n:2\r\n",     /* Both ranges include slot 1. */
        "*2\r\n+0\r\n:1\r\n",                 /* Start slot is a simple string instead of an integer. */
    };
    for (size_t i = 0; i < sizeof(ranges) / sizeof(*ranges); i++) {
        SCOPED_TRACE(i);
        fakeConnection *fake_conn = startTestRequest(false);
        onShardCompareConnected(&fake_conn->conn);
        fake_conn->conn.write_handler(&fake_conn->conn);
        /* Start a CLUSTER SHARDS reply for one shard with one primary, then supply the slot ranges separately. */
        simulateRemoteReply(fake_conn, "*1\r\n*6\r\n"
                                       "$2\r\nid\r\n$40\r\n0123456789012345678901234567890123456789\r\n"
                                       "$5\r\nnodes\r\n*1\r\n*2\r\n"
                                       "$4\r\nrole\r\n$6\r\nmaster\r\n"
                                       "$5\r\nslots\r\n");
        simulateRemoteReply(fake_conn, ranges[i]);
        ASSERT_EQ(1, completion_count);
        if (i == 0) {
            ASSERT_EQ(nullptr, completion_error);
            ASSERT_NE(nullptr, remote_slot_map);
            EXPECT_EQ(&remote_slot_map->shards[0], remote_slot_map->owner[0]);
            EXPECT_EQ(&remote_slot_map->shards[0], remote_slot_map->owner[16383]);
            freeShardSlotMap(remote_slot_map);
        } else {
            EXPECT_NE(nullptr, completion_error);
            EXPECT_EQ(nullptr, remote_slot_map);
        }
        connFreeFake(fake_conn);
    }
}

TEST(ShardCompare, ParsesPrimaryIPv6AndBothPortsAfterReplica) {
    fakeConnection *fake_conn = startTestRequest(false);
    onShardCompareConnected(&fake_conn->conn);
    fake_conn->conn.write_handler(&fake_conn->conn);
    static const char reply[] =
        "*1\r\n*6\r\n"
        "$2\r\nid\r\n$40\r\n0123456789012345678901234567890123456789\r\n"
        "$5\r\nslots\r\n*0\r\n"
        "$5\r\nnodes\r\n*2\r\n"
        /* Replica */
        "*6\r\n"
        "$4\r\nrole\r\n$7\r\nreplica\r\n"
        "$2\r\nip\r\n$9\r\n127.0.0.1\r\n"
        "$4\r\nport\r\n:6380\r\n"
        /* Primary */
        "*8\r\n"
        "$2\r\nip\r\n$11\r\n2001:DB8::1\r\n"
        "$4\r\nport\r\n:6379\r\n"
        "$8\r\ntls-port\r\n:6381\r\n"
        "$4\r\nrole\r\n$6\r\nmaster\r\n";
    simulateRemoteReply(fake_conn, reply);
    connFreeFake(fake_conn);
    ASSERT_EQ(nullptr, completion_error);
    ASSERT_NE(nullptr, remote_slot_map);
    shardMapEntry *shard = &remote_slot_map->shards[0];
    EXPECT_STREQ("2001:DB8::1", shard->primary_ip);
    EXPECT_EQ(6379, shard->primary_port);
    EXPECT_EQ(6381, shard->primary_tls_port);
    freeShardSlotMap(remote_slot_map);
}

/* --- Attachment validation ------------------------------------------- */

extern "C" {
}

static const char shard_id[] = "0123456789abcdef0123456789abcdef01234567";

static shardReplicationResult prepare(const char *ip,
                                      const char *port,
                                      const shardReplicationLocal *local,
                                      const shardReplicationUpstream *upstream,
                                      shardReplicationAttachment *attachment) {
    sds host = sdsnew(ip);
    sds service = sdsnew(port);
    shardReplicationResult result = clusterShardReplicatePrepare(host, service, local, upstream, attachment);
    sdsfree(host);
    sdsfree(service);
    return result;
}

TEST(ClusterShardReplicate, RejectsMalformedArgumentsBeforeUpstreamValidation) {
    shardReplicationLocal local = {true, SHARD_ROLE_DOWNSTREAM, NULL, 0};
    shardReplicationAttachment attachment = {};
    EXPECT_EQ(SHARD_REPL_INVALID_IP, prepare("localhost", "6379", &local, NULL, &attachment));
    EXPECT_EQ(SHARD_REPL_INVALID_IP, prepare("NO", "TWO", &local, NULL, &attachment));
    const char *ports[] = {"0", "-1", "65536", "6379x", "ONE"};
    for (size_t i = 0; i < sizeof(ports) / sizeof(ports[0]); i++) {
        EXPECT_EQ(SHARD_REPL_INVALID_PORT, prepare("127.0.0.1", ports[i], &local, NULL, &attachment));
    }
    sds ip = sdsnewlen("127.0.0.1\0x", 11);
    sds port = sdsnew("6379");
    EXPECT_EQ(SHARD_REPL_INVALID_IP, clusterShardReplicatePrepare(ip, port, &local, NULL, &attachment));
    sdsfree(ip);
    sdsfree(port);
    EXPECT_EQ(0, attachment.port);
}

TEST(ClusterShardReplicate, RequiresDownstreamPrimaryAndEveryReplicaBeforeConnecting) {
    shardReplicationRole roles[] = {SHARD_ROLE_DOWNSTREAM, SHARD_ROLE_UNKNOWN};
    shardReplicationLocal local = {false, SHARD_ROLE_UPSTREAM, roles, 2};
    shardReplicationAttachment attachment = {};
    EXPECT_EQ(SHARD_REPL_NOT_PRIMARY, prepare("127.0.0.1", "6379", &local, NULL, &attachment));
    EXPECT_EQ(SHARD_REPL_NOT_PRIMARY, prepare("NO", "ONE", &local, NULL, &attachment));
    local.primary = true;
    EXPECT_EQ(SHARD_REPL_NOT_DOWNSTREAM, prepare("127.0.0.1", "6379", &local, NULL, &attachment));
    EXPECT_EQ(SHARD_REPL_NOT_DOWNSTREAM, prepare("NO", "ONE", &local, NULL, &attachment));
    local.role = SHARD_ROLE_DOWNSTREAM;
    EXPECT_EQ(SHARD_REPL_REPLICA_UNVERIFIED, prepare("127.0.0.1", "6379", &local, NULL, &attachment));
    roles[1] = SHARD_ROLE_UPSTREAM;
    EXPECT_EQ(SHARD_REPL_NOT_DOWNSTREAM, prepare("127.0.0.1", "6379", &local, NULL, &attachment));
    roles[1] = SHARD_ROLE_DOWNSTREAM;
    EXPECT_EQ(SHARD_REPL_NEED_UPSTREAM, prepare("127.0.0.1", "6379", &local, NULL, &attachment));
    EXPECT_EQ(0, attachment.port);
}

TEST(ClusterShardReplicate, RevalidatesConfiguredEndpointAndPreservesAttachmentOnFailure) {
    shardReplicationLocal local = {true, SHARD_ROLE_DOWNSTREAM, NULL, 0};
    shardReplicationAttachment attachment = {};
    sds id = sdsnew(shard_id);
    sds other = sdsnew("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    sds invalid = sdsdup(id);
    invalid[0] = '!';
    sds short_id = sdsnew("abc");
    shardReplicationUpstream upstream = {SHARD_ROLE_UPSTREAM, id, true, id, false};
    EXPECT_EQ(SHARD_REPL_ATTACH, prepare("2001:0db8::1", "6379", &local, &upstream, &attachment));
    EXPECT_STREQ("2001:db8::1", attachment.ip);
    EXPECT_EQ(6379, attachment.port);
    EXPECT_EQ(0, memcmp(shard_id, attachment.shard_id, CLUSTER_NAMELEN));
    shardReplicationAttachment saved;
    memcpy(&saved, &attachment, sizeof(saved));
    EXPECT_EQ(SHARD_REPL_NEED_UPSTREAM, prepare("2001:db8::1", "6379", &local, NULL, &attachment));
    EXPECT_EQ(SHARD_REPL_UNCHANGED, prepare("2001:db8::1", "6379", &local, &upstream, &attachment));

    struct {
        shardReplicationUpstream reply;
        shardReplicationResult expected;
    } cases[] = {
        {{SHARD_ROLE_UNKNOWN, NULL, false, NULL, false}, SHARD_REPL_UPSTREAM_UNVERIFIED},
        {{SHARD_ROLE_DOWNSTREAM, NULL, false, NULL, false}, SHARD_REPL_NOT_UPSTREAM},
        {{SHARD_ROLE_UPSTREAM, NULL, true, id, false}, SHARD_REPL_INVALID_SHARD_ID},
        {{SHARD_ROLE_UPSTREAM, short_id, true, id, false}, SHARD_REPL_INVALID_SHARD_ID},
        {{SHARD_ROLE_UPSTREAM, invalid, true, id, false}, SHARD_REPL_INVALID_SHARD_ID},
        {{SHARD_ROLE_UPSTREAM, id, false, NULL, false}, SHARD_REPL_UPSTREAM_REPLICA},
        {{SHARD_ROLE_UPSTREAM, id, true, NULL, false}, SHARD_REPL_NO_MATCH},
        {{SHARD_ROLE_UPSTREAM, id, true, other, false}, SHARD_REPL_WRONG_SHARD},
        {{SHARD_ROLE_UPSTREAM, id, true, id, true}, SHARD_REPL_CONFLICT},
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        EXPECT_EQ(cases[i].expected, prepare("2001:db8::1", "6379", &local, &cases[i].reply, &attachment));
        EXPECT_EQ(0, memcmp(&saved, &attachment, sizeof(saved)));
    }
    upstream.claimed_by_other_shard = true;
    EXPECT_EQ(SHARD_REPL_CONFLICT, prepare("192.0.2.1", "6379", &local, &upstream, &attachment));
    EXPECT_EQ(0, memcmp(&saved, &attachment, sizeof(saved)));
    sdsfree(short_id);
    sdsfree(invalid);
    sdsfree(other);
    sdsfree(id);
}

TEST(ClusterShardReplicate, OnlySameVerifiedShardAndEndpointAreIdempotent) {
    shardReplicationLocal local = {true, SHARD_ROLE_DOWNSTREAM, NULL, 0};
    shardReplicationAttachment attachment = {};
    sds id = sdsnew(shard_id);
    shardReplicationUpstream upstream = {SHARD_ROLE_UPSTREAM, id, true, id, false};
    EXPECT_EQ(SHARD_REPL_ATTACH, prepare("192.0.2.1", "6379", &local, &upstream, &attachment));
    EXPECT_EQ(SHARD_REPL_ATTACH, prepare("192.0.2.1", "6380", &local, &upstream, &attachment));
    EXPECT_EQ(SHARD_REPL_ATTACH, prepare("192.0.2.2", "6380", &local, &upstream, &attachment));
    EXPECT_EQ(SHARD_REPL_UNCHANGED, prepare("192.0.2.2", "6380", &local, &upstream, &attachment));

    /* A replacement shard may reuse the old address after a fresh MATCH. */
    id[0] = 'f';
    EXPECT_EQ(SHARD_REPL_ATTACH, prepare("192.0.2.2", "6380", &local, &upstream, &attachment));
    EXPECT_EQ(0, memcmp(attachment.shard_id, id, CLUSTER_NAMELEN));
    sdsfree(id);
}

TEST(ClusterShardReplicate, DetachDoesNotRequirePeersAndCanBeRepeated) {
    shardReplicationLocal local = {true, SHARD_ROLE_DOWNSTREAM, NULL, 0};
    shardReplicationAttachment attachment = {};
    sds id = sdsnew(shard_id);
    shardReplicationUpstream upstream = {SHARD_ROLE_UPSTREAM, id, true, id, false};
    EXPECT_EQ(SHARD_REPL_ATTACH, prepare("192.0.2.1", "6379", &local, &upstream, &attachment));
    shardReplicationRole role = SHARD_ROLE_UNKNOWN;
    local.replica_roles = &role;
    local.replica_count = 1;
    EXPECT_EQ(SHARD_REPL_DETACH, prepare("nO", "One", &local, NULL, &attachment));
    EXPECT_EQ(0, attachment.port);
    EXPECT_STREQ("", attachment.ip);
    EXPECT_EQ(0, attachment.shard_id[0]);
    EXPECT_EQ(SHARD_REPL_UNCHANGED, prepare("NO", "ONE", &local, NULL, &attachment));
    sdsfree(id);
}
