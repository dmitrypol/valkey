/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

extern "C" {
#include "cluster_shardreplicate.h"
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
