# DEBUG accepts the binary extension payload and assigns the next local version.
proc ccr_peer {shard node ip role} {
    binary format a40a40a46Scx7 [string repeat $shard 40] [string repeat $node 40] $ip 6379 $role
}

proc ccr_snapshot {version role args} {
    return "[binary format WScx5 $version [llength $args] $role][join $args {}]"
}

proc wait_for_ccr {id expected} {
    wait_for_condition [expr {$::valgrind ? 3000 : 300}] 50 {
        ![catch {R $id debug ccr-shard-peers} actual] && $actual eq $expected
    } else {
        fail "Node $id did not converge on the expected CCR snapshot"
    }
}

start_cluster 3 1 {tags {external:skip cluster} overrides {cluster-ping-interval 100}} {
    set primary [ccr_peer a b 2001:db8::1 1]
    set replica [ccr_peer a c 127.0.0.1 0]
    set other [ccr_peer d e 2001:db8::2 1]
    set downstream [ccr_snapshot 1 2 $primary $replica]
    set upstream [ccr_snapshot 2 1 $primary $other]
    set detached [ccr_snapshot 3 0]
    set tries [expr {$::valgrind ? 3000 : 300}]

    test "CCR validates lengths, roles, IDs, endpoints and peer membership before changing state" {
        wait_for_cluster_state ok
        wait_replica_online [srv 0 client]
        foreach invalid [list x [string range $downstream 0 end-8] "$downstream[binary format x8]" \
            [binary format WScx5 1 65535 2] [ccr_snapshot 0 3] [ccr_snapshot 0 0 $primary] \
            [ccr_snapshot 0 1] [ccr_snapshot 0 1 $replica] [ccr_snapshot 0 1 $primary $primary] \
            [ccr_snapshot 0 2 $replica] [ccr_snapshot 0 2 $primary $primary] \
            [ccr_snapshot 0 2 $other $replica] [ccr_snapshot 0 2 $primary $replica $replica] \
            [ccr_snapshot 0 2 [ccr_peer ! b ::1 1]] [ccr_snapshot 0 2 [ccr_peer a b invalid 1]] \
            [ccr_snapshot 0 2 [ccr_peer a b [string repeat x 46] 1]] \
            [ccr_snapshot 0 2 [ccr_peer a b ::1 2]] \
            [ccr_snapshot 0 2 [string replace $primary 126 127 [binary format S 0]]]] {
            assert_error {*Invalid CCR*} {R 0 debug ccr-shard-peers $invalid}
        }
        assert_equal {} [R 0 debug ccr-shard-peers]
        assert_error {*Only a primary*} {R 3 debug ccr-shard-peers $downstream}
    }

    test "CCR relays IPv6 and IPv4 endpoints only within the owning shard" {
        R 0 debug ccr-shard-peers $downstream
        wait_for_ccr 3 $downstream
        assert_equal $downstream [R 3 debug ccr-shard-peers for [R 0 cluster myid]]
        assert_equal {} [R 0 debug ccr-shard-peers for [R 1 cluster myid]]
        assert_equal {} [R 1 debug ccr-shard-peers]
        R 0 debug ccr-shard-peers $upstream
        wait_for_ccr 3 $upstream
    }

    test "A returning replica learns a versioned detach" {
        R 3 debug drop-cluster-packet-filter -2
        test_defer {R 3 debug drop-cluster-packet-filter -1}
        R 0 debug ccr-shard-peers $detached
        assert_equal $upstream [R 3 debug ccr-shard-peers]
        R 3 debug drop-cluster-packet-filter -1
        wait_for_ccr 3 $detached
    }

    test "Promoted primary retains detach and adopts a returning replica's higher version" {
        R 3 debug drop-cluster-packet-filter -2
        test_defer {R 3 debug drop-cluster-packet-filter -1}
        R 0 debug ccr-shard-peers $downstream
        R 0 debug ccr-shard-peers $upstream
        R 3 cluster failover takeover
        assert_equal $detached [R 3 debug ccr-shard-peers]
        R 3 debug ccr-shard-peers $downstream
        assert_equal [ccr_snapshot 4 2 $primary $replica] [R 3 debug ccr-shard-peers]
        wait_for_condition $tries 50 {
            [s 0 role] eq "slave"
        } else {
            fail "Old primary did not become a replica"
        }
        R 3 debug drop-cluster-packet-filter -1
        wait_for_ccr 3 [ccr_snapshot 5 1 $primary $other]
        R 3 debug ccr-shard-peers $detached
        wait_for_ccr 0 [ccr_snapshot 6 0]
    }

    test "Replica follows its current primary on an equal version conflict" {
        wait_replica_online [srv -3 client]
        R 0 debug drop-cluster-packet-filter -2
        test_defer {R 0 debug drop-cluster-packet-filter -1}
        R 3 debug ccr-shard-peers $upstream
        R 0 cluster failover takeover
        R 0 debug ccr-shard-peers $downstream
        R 0 debug drop-cluster-packet-filter -1
        wait_for_ccr 3 [ccr_snapshot 7 2 $primary $replica]
    }

    test "Replica changing shards discards its previous CCR snapshot" {
        R 3 cluster replicate [R 1 cluster myid]
        assert_equal {} [R 3 debug ccr-shard-peers]
    }
}
