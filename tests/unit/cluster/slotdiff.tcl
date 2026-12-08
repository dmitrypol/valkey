# Form an independent cluster with the given primary slot ranges.
proc setup_slotdiff_cluster {ranges} {
    set first [lindex $ranges 0 0]
    set nodes {}
    foreach range $ranges {
        lassign $range id start end
        if {$id ni $nodes} {lappend nodes $id}
        R $id cluster addslotsrange $start $end
    }
    foreach id $nodes {
        R $id cluster set-config-epoch [expr {$id + 1}]
        if {$id != $first} {
            R $first cluster meet [srv -$id host] [srv -$id port]
        }
    }
    foreach id $nodes {
        wait_for_condition 100 50 {
            [CI $id cluster_state] eq "ok" &&
            [CI $id cluster_size] == [llength $nodes]
        } else {
            fail "Cluster did not converge on node $id"
        }
    }
}

start_multiple_servers 5 {tags {cluster singledb external:skip} overrides {
    cluster-enabled yes cluster-ping-interval 100
}} {
    setup_slotdiff_cluster {{0 0 0} {1 1 1} {0 2 5460} {1 5461 16383}}
    setup_slotdiff_cluster {{2 0 0} {3 1 1} {2 2 5999} {3 6000 8999} {2 9000 9009} {3 9010 16383}}
    setup_slotdiff_cluster {{4 0 16383}}

    test "SLOTDIFF groups disjoint slot ranges for the same downstream shard" {
        set result [R 0 cluster slotdiff [srv -3 host] [srv -3 port]]
        assert_equal MISMATCH [dict get $result status]
        assert_equal 2 [dict get $result shard_counts downstream]
        assert_equal 2 [dict get $result shard_counts upstream]
        assert_equal 549 [dict get $result mismatched_slots]
        set ranges [list {first_slot 5461 last_slot 5999 upstream_shard shard-1} \
                         {first_slot 9000 last_slot 9009 upstream_shard shard-1}]
        assert_equal [list [list downstream_shard shard-2 ranges $ranges]] [dict get $result differences]
    }

    test "SLOTDIFF reports shard counts and slot differences when counts differ" {
        set result [R 1 cluster slotdiff [srv -4 port]]
        assert_equal MISMATCH [dict get $result status]
        assert_equal 2 [dict get $result shard_counts downstream]
        assert_equal 1 [dict get $result shard_counts upstream]
        assert_equal 10924 [dict get $result mismatched_slots]
        set ranges [list {first_slot 1 last_slot 1 upstream_shard shard-1} \
                         {first_slot 5461 last_slot 16383 upstream_shard shard-1}]
        assert_equal [list [list downstream_shard shard-2 ranges $ranges]] [dict get $result differences]
    }

    test "SLOTDIFF compares identical layouts independently of the queried node" {
        set result [R 0 cluster slotdiff [srv -1 port]]
        assert_equal ALIGNED [dict get $result status]
        assert_equal 0 [dict get $result mismatched_slots]
        assert_equal {} [dict get $result differences]
    }

    test "SLOTDIFF preserves shard labels while a shard's first slot is migrating" {
        R 0 cluster setslot 0 migrating [R 1 cluster myid]
        set result [R 0 cluster slotdiff [srv -1 port]]
        R 0 cluster setslot 0 stable
        assert_equal MISMATCH [dict get $result status]
        assert_equal 1 [dict get $result mismatched_slots]
        set shard [lindex [dict get $result differences] 0]
        set range [lindex [dict get $shard ranges] 0]
        assert_equal 0 [dict get $range first_slot]
        assert_equal 0 [dict get $range last_slot]
        assert_equal {} [dict get $shard downstream_shard]
        assert_equal shard-1 [dict get $range upstream_shard]
    }

    test "SLOTDIFF requester can be unblocked while the remote node is paused" {
        set rd [valkey_deferring_client]
        $rd client id
        set id [$rd read]
        R 4 client pause 3000 all
        $rd cluster slotdiff [srv -4 port]
        wait_for_blocked_clients_count 1
        assert_equal PONG [R 0 ping]
        assert_equal 1 [R 0 client unblock $id error]
        assert_error {UNBLOCKED *} {$rd read}
        R 4 client unpause
        $rd close
        assert_equal ALIGNED [dict get [R 0 cluster slotdiff [srv -1 port]] status]
    }

    test "SLOTDIFF releases the requesting client after a remote timeout" {
        set old [lindex [R 0 config get repl-timeout] 1]
        R 0 config set repl-timeout 1
        R 4 client pause 3000 all
        assert_error {ERR *Timed out*} {R 0 cluster slotdiff [srv -4 port]}
        R 4 client unpause
        R 0 config set repl-timeout $old
        assert_equal 0 [s 0 blocked_clients]
    }

    test "SLOTDIFF authenticates only with credentials supplied for the diagnostic" {
        R 4 config set requirepass test-default-password
        R 4 auth test-default-password
        R 4 acl setuser slotdiff-test on >test-acl-password +replconf
        R 0 config set primaryauth test-default-password
        assert_error {ERR *rejected*} {R 0 cluster slotdiff [srv -4 port]}
        set reply [R 0 cluster slotdiff [srv -4 port] AUTH default test-default-password]
        assert_equal MISMATCH [dict get $reply status]
        set reply [R 0 cluster slotdiff [srv -4 host] [srv -4 port] AUTH slotdiff-test test-acl-password]
        assert_equal MISMATCH [dict get $reply status]
        assert_error {ERR *rejected*} {R 0 cluster slotdiff [srv -4 port] AUTH default invalid-password}
        R 0 config set primaryauth ""
        R 4 acl deluser slotdiff-test
        R 4 config set requirepass ""
    }

    test "SLOTDIFF requires a username and password for AUTH" {
        assert_error {ERR syntax error*} {R 0 cluster slotdiff [srv -4 port] AUTH password-only}
        assert_error {ERR syntax error*} {R 0 cluster slotdiff [srv -4 port] AUTH2 username password}
    }

    test "SLOTDIFF redacts credentials when the endpoint is invalid" {
        set old [lindex [R 0 config get commandlog-execution-slower-than] 1]
        R 0 config set commandlog-execution-slower-than 0
        assert_error {ERR *IP address*} {
            R 0 cluster slotdiff invalid 6379 AUTH private-name private-password
        }
        set args [lindex [R 0 commandlog get 1 slow] 0 3]
        R 0 config set commandlog-execution-slower-than $old
        assert_equal {cluster slotdiff invalid 6379 AUTH (redacted) (redacted)} $args
    }
}
