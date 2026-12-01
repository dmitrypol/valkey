start_multiple_servers 5 {tags {cluster singledb external:skip} overrides {
    cluster-enabled yes cluster-ping-interval 100
}} {
    setup_slot_range_cluster {{0 0 5460} {1 5461 16383}}
    setup_slot_range_cluster {{2 0 5999} {3 6000 16383}}
    setup_slot_range_cluster {{4 0 16383}}

    test "SLOTTOPOLOGY reports contiguous ownership differences and their slot count" {
        set result [R 0 cluster slottopology [srv -3 host] [srv -3 port]]
        assert_equal MISMATCH [dict get $result status]
        assert_equal 2 [dict get $result shard_counts cluster1]
        assert_equal 2 [dict get $result shard_counts cluster2]
        assert_equal 539 [dict get $result mismatched_slots]
        assert_equal 1 [llength [dict get $result mismatches]]
        set range [lindex [dict get $result mismatches] 0]
        assert_equal 5461 [dict get $range first_slot]
        assert_equal 5999 [dict get $range last_slot]
        assert_equal shard-2 [dict get $range cluster1_owner]
        assert_equal shard-1 [dict get $range cluster2_owner]
        assert_equal shard-2 [dict get $range expected_cluster2_owner]
    }

    test "SLOTTOPOLOGY reports shard count mismatch separately" {
        set result [R 1 cluster slottopology [srv -4 port]]
        assert_equal MISMATCH [dict get $result status]
        assert_equal 2 [dict get $result shard_counts cluster1]
        assert_equal 1 [dict get $result shard_counts cluster2]
        assert_equal {} [dict get $result mismatched_slots]
        assert_equal SHARD_COUNT_MISMATCH [dict get [lindex [dict get $result mismatches] 0] type]
    }

    test "SLOTTOPOLOGY compares identical layouts independently of the queried node" {
        set result [R 0 cluster slottopology [srv -1 port]]
        assert_equal ALIGNED [dict get $result status]
        assert_equal 0 [dict get $result mismatched_slots]
        assert_equal {} [dict get $result mismatches]
    }

    test "SLOTTOPOLOGY reports locally migrating slots even when both views agree" {
        R 0 cluster setslot 123 migrating [R 1 cluster myid]
        set result [R 0 cluster slottopology [srv 0 port]]
        R 0 cluster setslot 123 stable
        assert_equal MISMATCH [dict get $result status]
        assert_equal 1 [dict get $result mismatched_slots]
        set range [lindex [dict get $result mismatches] 0]
        assert_equal 123 [dict get $range first_slot]
        assert_equal 123 [dict get $range last_slot]
        assert_equal {} [dict get $range cluster1_owner]
    }

    test "SLOTTOPOLOGY requester can be unblocked while the remote node is paused" {
        set rd [valkey_deferring_client]
        $rd client id
        set id [$rd read]
        R 4 client pause 10000 all
        $rd cluster slottopology [srv -4 port]
        wait_for_blocked_clients_count 1
        assert_equal PONG [R 0 ping]
        assert_equal 1 [R 0 client unblock $id error]
        assert_error {UNBLOCKED *} {$rd read}
        R 4 client unpause
        $rd close
        assert_equal ALIGNED [dict get [R 0 cluster slottopology [srv -1 port]] status]
    }

    test "SLOTTOPOLOGY releases the requesting client after a remote timeout" {
        set old [lindex [R 0 config get repl-timeout] 1]
        R 0 config set repl-timeout 1
        R 4 client pause 10000 all
        assert_error {ERR *Timed out*} {R 0 cluster slottopology [srv -4 port]}
        R 4 client unpause
        R 0 config set repl-timeout $old
        assert_equal 0 [s 0 blocked_clients]
    }

    test "SLOTTOPOLOGY authenticates only with credentials supplied for the diagnostic" {
        R 4 config set requirepass test-default-password
        R 4 auth test-default-password
        R 4 acl setuser topology-test on >test-acl-password +replconf
        R 0 config set primaryauth test-default-password
        assert_error {ERR *rejected*} {R 0 cluster slottopology [srv -4 port]}
        set reply [R 0 cluster slottopology [srv -4 port] AUTH test-default-password]
        assert_equal MISMATCH [dict get $reply status]
        set reply [R 0 cluster slottopology [srv -4 host] [srv -4 port] AUTH2 topology-test test-acl-password]
        assert_equal MISMATCH [dict get $reply status]
        assert_error {ERR *rejected*} {R 0 cluster slottopology [srv -4 port] AUTH invalid-password}
        R 0 config set primaryauth ""
        R 4 acl deluser topology-test
        R 4 config set requirepass ""
    }

    test "SLOTTOPOLOGY redacts credentials when the endpoint is invalid" {
        set old [lindex [R 0 config get commandlog-execution-slower-than] 1]
        R 0 config set commandlog-execution-slower-than 0
        assert_error {ERR *IP address*} {
            R 0 cluster slottopology invalid 6379 AUTH2 private-name private-password
        }
        set args [lindex [R 0 commandlog get 1 slow] 0 3]
        R 0 config set commandlog-execution-slower-than $old
        assert_equal {cluster slottopology invalid 6379 AUTH2 (redacted) (redacted)} $args
    }
}
