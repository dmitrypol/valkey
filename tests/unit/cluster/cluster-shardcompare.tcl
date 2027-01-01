proc assert_shardcompare_pairs {result} {
    set pairs [dict get $result shard_pairs]
    assert_equal 2 [llength $pairs]
    set ids {}
    foreach pair $pairs {
        set id [dict get $pair local_shard_id]
        lappend ids $id
        set ref [expr {$id eq [R 2 cluster myshardid] ? 0 : 1}]
        assert_equal [R $ref cluster myshardid] [dict get $pair remote_shard_id]
        assert_equal {local_shard_id remote_shard_id remote_primary_endpoint} [dict keys $pair]
        set endpoint [dict get $pair remote_primary_endpoint]
        assert_equal {ip port} [dict keys $endpoint]
        assert_equal [srv -$ref host] [dict get $endpoint ip]
        assert_equal [srv -$ref port] [dict get $endpoint port]
    }
    assert_equal [lsort [list [R 2 cluster myshardid] [R 3 cluster myshardid]]] $ids
}

# R 2 and R 3 form the local cluster. Build a separate reference cluster
# explicitly because start_cluster checks convergence across all servers.
start_cluster 2 0 {tags {cluster network external:skip}} {
    start_multiple_servers 2 {overrides {cluster-enabled yes cluster-ping-interval 100}} {
        set host [srv 0 host]
        set port [srv 0 port]
        set budget [expr {$::valgrind ? 3000 : 300}]

        test "SHARDCOMPARE validates ownership before comparing counts" {
            R 0 cluster addslotsrange 0 8191
            assert_error {*Incomplete remote slot map: slot 8192 has no owner*} {
                R 2 cluster shardcompare $host $port
            }
            R 0 cluster addslotsrange 8192 16383
            set result [R 2 cluster shardcompare $host $port]
            assert_equal 2 [dict size $result]
            assert_equal SHARD_COUNT_MISMATCH [dict get $result status]
            assert_equal 2 [dict get $result shard_counts local]
            assert_equal 1 [dict get $result shard_counts remote]
        }

        test "SHARDCOMPARE reports inclusive migrations using local shard IDs" {
            R 0 cluster delslotsrange 8194 16383
            R 1 cluster addslotsrange 8194 16383
            R 0 cluster meet [srv -1 host] [srv -1 port]
            wait_for_condition $budget 50 {
                [CI 0 cluster_slots_assigned] == 16384 &&
                [CI 1 cluster_slots_assigned] == 16384 &&
                [R 0 cluster slots] eq [R 1 cluster slots]
            } else {fail "Reference cluster did not converge"}
            foreach proto {2 3} {
                set rc [valkey_client_by_addr [srv -2 host] [srv -2 port]]
                test_defer [list $rc close]
                $rc hello $proto
                set result [$rc cluster shardcompare $host $port]
                assert_equal SLOT_MISMATCH [dict get $result status]
                assert_shardcompare_pairs $result
            }
            assert_equal 2 [dict get $result mismatched_slot_count]
            set slot_ranges [dict get $result recommended_slot_migrations]
            assert_equal 1 [llength $slot_ranges]
            set range [lindex $slot_ranges 0]
            assert_equal 8192 [dict get $range start_slot]
            assert_equal 8193 [dict get $range end_slot]
            assert_equal [R 3 cluster myshardid] [dict get $range source_local_shard_id]
            assert_equal [R 2 cluster myshardid] [dict get $range target_local_shard_id]
        }

        test "SHARDCOMPARE matches from either node in RESP2 and RESP3" {
            foreach slot {8192 8193} {
                foreach node {0 1} {
                    R $node cluster setslot $slot node [R 1 cluster myid]
                }
            }
            wait_for_condition $budget 50 {
                [R 0 cluster slots] eq [R 1 cluster slots] &&
                [lindex [R 0 cluster slots] 0 1] == 8191
            } else {fail "Reference slot change did not converge"}
            foreach proto {2 3} {
                set rc [valkey_client_by_addr [srv -3 host] [srv -3 port]]
                test_defer [list $rc close]
                $rc hello $proto
                set result [$rc cluster shardcompare $host [srv -1 port]]
                assert_equal 5 [dict size $result]
                assert_equal MATCH [dict get $result status]
                assert_equal 0 [dict get $result mismatched_slot_count]
                assert_equal {} [dict get $result recommended_slot_migrations]
                assert_shardcompare_pairs $result
            }
        }

        test "SHARDCOMPARE AUTH errors, authorization and command log redaction" {
            R 0 acl setuser compareuser on >comparepwd +cluster|shards
            test_defer {R 0 acl deluser compareuser}
            test_config_set {R 2} commandlog-execution-slower-than 0
            R 2 commandlog reset slow
            assert_error {*Invalid remote port*} {
                R 2 cluster shardcompare $host 0 AUTH compareuser comparepwd
            }
            set result [R 2 cluster shardcompare localhost $port AUTH compareuser comparepwd TIMEOUT 5000]
            assert_equal MATCH [dict get $result status]
            set logged 0
            foreach entry [R 2 commandlog get -1 slow] {
                set args [lindex $entry 3]
                if {[lindex $args 1] ne "shardcompare"} continue
                assert_equal {(redacted) (redacted)} [lrange $args 5 6]
                incr logged
            }
            assert_equal 2 $logged
            assert_error {*authentication rejected*} {
                R 2 cluster shardcompare $host $port AUTH compareuser wrong
            }
            R 0 acl setuser compareuser -cluster|shards
            assert_error {*CLUSTER SHARDS rejected*} {
                R 2 cluster shardcompare $host $port AUTH compareuser comparepwd
            }
        }

        test "SHARDCOMPARE validates options and reports connection failures" {
            foreach opts {{TIMEOUT 0} {TIMEOUT -1} {TIMEOUT 1.2} {TIMEOUT 9223372036854775807}
                          {TIMEOUT 1 TIMEOUT 2} {AUTH u} {AUTH u p AUTH u p} {UNKNOWN}} {
                assert_error {ERR *} {R 2 cluster shardcompare $host $port {*}$opts}
            }
            set unused [find_available_port $::baseport $::portcount]
            assert_error {*connection failed*} {R 2 cluster shardcompare $host $unused}
        }

        test "SHARDCOMPARE timeout and disconnect do not block unrelated clients" {
            pause_process [srv -1 pid]
            set paused_port [srv -1 port]
            set rd [valkey_deferring_client -2]
            test_defer [list $rd close]
            $rd cluster shardcompare $host $paused_port TIMEOUT [expr {$::valgrind ? 5000 : 1000}]
            wait_for_blocked_clients_count 1 $budget 10 -2
            assert_equal PONG [R 2 ping]
            assert_error {*timed out*} {$rd read}
            set other [valkey_deferring_client -2]
            $other cluster shardcompare $host $paused_port
            wait_for_blocked_clients_count 1 $budget 10 -2
            $other close
            wait_for_blocked_clients_count 0 $budget 10 -2
            resume_process [srv -1 pid]
            assert_equal MATCH [dict get [R 2 cluster shardcompare $host $port] status]
        }
    }
}
