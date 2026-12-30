start_server {tags {external:skip}} {
    test {CLUSTER SHARDREPLICATE requires cluster mode} {
        assert_error {*cluster support disabled*} {r cluster shardreplicate NO ONE}
    }
}

start_cluster 1 1 {tags {external:skip cluster}} {
    test {CLUSTER SHARDREPLICATE registration, syntax and local role checks} {
        set cmd [lindex [R 0 command info cluster|shardreplicate] 0]
        assert_equal cluster|shardreplicate [lindex $cmd 0]
        assert_equal 4 [lindex $cmd 1]
        assert_match {*SHARDREPLICATE*} [R 0 cluster help]
        assert_error {*wrong number of arguments*} {R 0 cluster shardreplicate}
        assert_error {*wrong number of arguments*} {R 0 cluster shardreplicate NO ONE extra}
        assert_error {*Invalid upstream IP*} {R 0 cluster shardreplicate localhost 6379}
        assert_error {*Invalid upstream port*} {R 0 cluster shardreplicate ::1 65536}
        assert_error {*downstream shard primary*} {R 1 cluster shardreplicate NO ONE}
        assert_error {*Expected downstream CCR role*} {R 0 cluster shardreplicate 127.0.0.1 6379}
        assert_error {*Expected downstream CCR role*} {R 0 cluster shardreplicate NO ONE}
    }

    test {CLUSTER SHARDREPLICATE refuses unverified local replicas before connecting} {
        R 0 debug shardreplicate set downstream
        test_defer {R 0 debug shardreplicate clear}
        assert_error {*Cannot verify CCR role of downstream replica*} {R 0 cluster shardreplicate 127.0.0.1 1}
    } {} {needs:debug}
}

# The two clusters intentionally have independent slot maps.
start_cluster 1 0 {tags {external:skip cluster}} {
    start_server {overrides {cluster-enabled yes}} {
        r cluster addslotsrange 0 16383
        wait_for_condition 300 50 {
            [CI 0 cluster_state] eq "ok" && [CI 1 cluster_state] eq "ok"
        } else {
            fail "Both independent clusters must own all slots before attachment"
        }
        set ip [srv -1 host]
        set port [srv -1 port]
        set retries [expr {$::valgrind ? 3000 : 300}]

        test {CLUSTER SHARDREPLICATE rejects wrong roles and conflicting attachments without replacing data} {
            r set original kept
            test_defer {r del original}
            r debug shardreplicate set downstream
            test_defer {r debug shardreplicate clear}
            assert_error {*Expected upstream CCR role*} {r cluster shardreplicate $ip $port}
            r -1 debug shardreplicate set upstream
            test_defer {r -1 debug shardreplicate clear}
            test_config_set r primaryuser shardtest
            test_config_set r primaryauth invalid
            assert_error {*Upstream authentication failed*} {r cluster shardreplicate $ip $port}
            r -1 acl setuser shardtest on >test-password +cluster|info +role
            test_defer {r -1 acl deluser shardtest}
            test_config_set r primaryauth test-password
            assert_error {*Upstream rejected CLUSTER SHARDS*} {r cluster shardreplicate $ip $port}
            r -1 acl setuser shardtest +cluster|shards
            r debug shardreplicate set conflict
            assert_error {*Another shard*} {r cluster shardreplicate $ip $port}
            assert_equal kept [r get original]
            assert_equal 0 [s -1 connected_slaves]
        } {} {needs:debug}

        test {CLUSTER SHARDREPLICATE cancels pending validation on detach or timeout} {
            r debug shardreplicate set downstream
            test_defer {r debug shardreplicate clear}
            # Leave the connections unanswered while testing client cancellation and timeout.
            set listener [socket -server {apply {{channel host port} {lappend ::shard_channels $channel}}} -myaddr 127.0.0.1 0]
            set ::shard_channels {}
            test_defer {
                close $listener
                foreach channel $::shard_channels {close $channel}
                unset ::shard_channels
            }
            set silent_port [lindex [fconfigure $listener -sockname] 2]
            set rd [valkey_deferring_client]
            test_defer {$rd close}
            $rd cluster shardreplicate 127.0.0.1 $silent_port
            wait_for_blocked_clients_count 1
            assert_equal PONG [r ping]
            assert_equal OK [r cluster shardreplicate NO ONE]
            assert_error {*canceled*} {$rd read}
            test_config_set r repl-timeout 1
            assert_error {*Timed out*} {r cluster shardreplicate 127.0.0.1 $silent_port}
            assert_equal {} [CI 0 upstream_shard_id]
        } {} {needs:debug}

        test {CLUSTER SHARDREPLICATE loads a snapshot, streams as primary and detaches idempotently} {
            r -1 debug shardreplicate set upstream
            test_defer {r -1 debug shardreplicate clear}
            r -1 acl setuser shardtest on >test-password +cluster|info +cluster|shards +role +ping +replconf +psync +debug|shardreplicate
            test_defer {r -1 acl deluser shardtest}
            test_config_set r primaryuser shardtest
            test_config_set r primaryauth test-password
            test_config_set {r -1} repl-diskless-sync-delay 0
            r -1 set shard-key initial
            test_defer {r -1 del shard-key}
            r debug shardreplicate set downstream
            test_defer {r debug shardreplicate clear}
            assert_equal OK [r cluster shardreplicate $ip $port]
            test_defer_fail {r cluster shardreplicate NO ONE}
            wait_for_condition $retries 100 {
                ![catch {r get shard-key} value] && $value eq "initial"
            } else {
                fail "Initial snapshot did not reach the downstream: [r cluster info]"
            }
            assert_equal master [lindex [r role] 0]
            assert_equal master [s role]
            assert_match {*myself,master*} [r cluster nodes]
            assert_equal [r -1 cluster myshardid] [getInfoProperty [r cluster info] upstream_shard_id]
            assert_not_equal [s -1 master_replid] [s master_replid]
            assert_error {READONLY*} {r set shard-key forbidden}
            set full_syncs [s -1 sync_full]
            assert_equal OK [r cluster shardreplicate $ip $port]
            assert_error {*Invalid upstream port*} {r cluster shardreplicate $ip 65536}
            r -1 multi
            r -1 set shard-key updated
            r -1 incr "{shard-key}counter"
            r -1 exec
            test_defer {r -1 del "{shard-key}counter"}
            wait_for_condition $retries 100 {
                [r get shard-key] eq "updated"
            } else {
                fail "Existing attachment stopped streaming after retry"
            }
            assert_equal 1 [r get "{shard-key}counter"]
            assert_equal $full_syncs [s -1 sync_full]
            # The validation socket stays open as a separate control link.
            set version [CI 0 upstream_topology_version]
            test_config_set {r -1} cluster-announce-client-ipv4 192.0.2.29
            wait_for_condition $retries 100 {
                [CI 0 upstream_topology_version] > $version &&
                [string match {*ip=192.0.2.29,*} [CI 0 upstream_node0]]
            } else {
                fail "The topology cache did not pick up the new address"
            }
            set refreshes [getInfoProperty [r cluster info] upstream_topology_refreshes]
            wait_for_condition $retries 100 {
                [getInfoProperty [r cluster info] upstream_topology_refreshes] > $refreshes
            } else {
                fail "Upstream topology refresh did not complete"
            }
            assert_equal 1 [getInfoProperty [r cluster info] upstream_node_count]
            assert_equal $full_syncs [s -1 sync_full]

            # An unverifiable source must not serve PSYNC, even on reconnect.
            set partial_syncs [s -1 sync_partial_ok]
            set cached [CI 0 upstream_node0]
            r -1 debug shardreplicate clear
            assert_error {*Expected upstream CCR role*} {r cluster shardreplicate $ip $port}
            assert_equal 1 [r -1 client kill type replica]
            wait_for_condition $retries 100 {
                [CI 0 upstream_link_status] eq "down" && [CI 0 upstream_topology_age_seconds] >= 2
            } else {
                fail "An unverified source was accepted"
            }
            assert_equal $cached [CI 0 upstream_node0]
            set offset [s master_repl_offset]
            r -1 set shard-key reconnect
            assert_equal updated [r get shard-key]
            assert_equal $offset [s master_repl_offset]
            r -1 debug shardreplicate set upstream
            wait_for_condition $retries 100 {
                [s -1 sync_partial_ok] > $partial_syncs && [r get shard-key] eq "reconnect" &&
                [CI 0 upstream_topology_refreshes] > $refreshes
            } else {
                fail "Upstream did not resume using partial synchronization"
            }
            assert_equal $full_syncs [s -1 sync_full]
            wait_for_condition $retries 100 {
                [CI 0 upstream_replid] eq [CI 1 upstream_replid] &&
                [s master_repl_offset] == [CI 1 upstream_repl_offset] &&
                [CI 0 downstream_applied_repl_offset] == [s master_repl_offset]
            } else {
                fail "Applied offsets diverged after catch-up"
            }
            # Hold the link down until the upstream backlog has evicted the gap.
            test_config_set {r -1} repl-backlog-size 16384
            r -1 debug shardreplicate clear
            assert_equal 1 [r -1 client kill type replica]
            wait_for_condition $retries 100 {
                [CI 0 upstream_link_status] eq "down"
            } else {
                fail "Stream did not disconnect"
            }
            set last_applied [CI 0 downstream_applied_repl_offset]
            set payload [string repeat x 32768]
            for {set i 0} {$i < 16} {incr i} {
                r -1 set shard-key $payload
            }
            r -1 set shard-key replaced
            wait_for_condition $retries 100 {
                [s -1 repl_backlog_first_byte_offset] > $last_applied + 1
            } else {
                fail "Backlog still covers the missing bytes"
            }
            r -1 debug shardreplicate set upstream
            wait_for_condition $retries 100 {
                [s -1 sync_full] > $full_syncs && ![catch {r get shard-key} value] && $value eq "replaced"
            } else {
                fail "Missing backlog did not cause a replacement snapshot"
            }
            assert_equal OK [r cluster shardreplicate NO ONE]
            assert_equal OK [r cluster shardreplicate NO ONE]
            wait_for_condition $retries 100 {
                [r -1 client list type replica] eq {}
            } else {
                fail "Upstream still has a replica after detach"
            }
            r -1 set shard-key detached
            assert_equal replaced [r get shard-key]
            assert_equal {} [getInfoProperty [r cluster info] upstream_shard_id]
            assert_error {READONLY*} {r set shard-key forbidden}
        } {} {needs:debug}
    }
}
