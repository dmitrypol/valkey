proc ccr_scenario {node scenario} {
    assert_equal OK [R $node DEBUG CCR-INFO SET $scenario]
    set ccr [R $node CLUSTER INFO CCR]
    assert_equal [R $node CLUSTER MYSHARDID] [getInfoProperty $ccr local_shard_id]
    assert_match "*\r\n\r\n$ccr" [R $node CLUSTER INFO]
    return $ccr
}

start_cluster 1 1 {tags {external:skip cluster}} {
    foreach protocol {2 3} {
        test "CLUSTER INFO includes the same CCR section as CLUSTER INFO CCR in RESP$protocol" {
            wait_for_cluster_state ok
            wait_for_sync [Rn 1]
            wait_replica_online [Rn 0]
            assert_equal 1 [getInfoProperty [R 0 INFO REPLICATION] connected_slaves]

            foreach node {0 1} {
                R $node HELLO $protocol
                set shard_id [R $node CLUSTER MYSHARDID]
                R $node MULTI
                R $node CLUSTER INFO
                R $node CLUSTER INFO CCR
                R $node INFO REPLICATION
                lassign [R $node EXEC] info ccr replication

                assert_match "cluster_state:*\r\n*" $info
                assert_match "# CCR\r\n*" $ccr
                set section_start [string first "\r\n\r\n# CCR\r\n" $info]
                assert {$section_start >= 0}
                assert_equal $ccr [string range $info [expr {$section_start + 4}] end]
                assert_equal upstream [getInfoProperty $ccr role]
                assert_equal {} [getInfoProperty $ccr upstream_topology_age_seconds]
                assert_equal $shard_id [getInfoProperty $ccr local_shard_id]
                assert_equal 0 [getInfoProperty $ccr connected_downstreams]
                assert {![regexp -line {^downstream[0-9]+:} $ccr]}
                if {$node == 0} {
                    assert_equal [getInfoProperty $replication master_replid] [getInfoProperty $ccr upstream_replid]
                    assert_equal [getInfoProperty $replication master_repl_offset] [getInfoProperty $ccr upstream_repl_offset]
                    assert_equal [getInfoProperty $replication repl_backlog_size] [getInfoProperty $ccr repl_backlog_size]
                } else {
                    assert {![regexp -line {^upstream_replid:} $ccr]}
                }
            }
        }
    }

    test "CLUSTER INFO rejects unsupported sections and extra arguments" {
        assert_error {*wrong number of arguments*} {R 0 CLUSTER INFO unsupported}
        assert_error {*wrong number of arguments*} {R 0 CLUSTER INFO CCR extra}
    }

    test "CCR upstream counts only connected downstream primaries" {
        test_defer {R 0 DEBUG CCR-INFO CLEAR}
        set both [ccr_scenario 0 upstream-two-downstreams]
        assert_equal upstream [getInfoProperty $both role]
        assert_equal 2 [getInfoProperty $both connected_downstreams]
        set first [getInfoProperty $both downstream0]
        set second [getInfoProperty $both downstream1]
        assert_match "shard_id=d41a*,node_id=d101*,ip=2001:db8:1::10,port=6379,state=online,offset=9100,lag=1" $first
        assert_match "shard_id=e72c*,node_id=e201*,ip=2001:db8:2::10,port=6379,state=online,offset=8750,lag=2" $second
        assert_equal 9200 [getInfoProperty $both upstream_repl_offset]
        assert_equal 1 [getInfoProperty [R 0 INFO REPLICATION] connected_slaves]
        assert_equal 0 [getInfoProperty [R 1 CLUSTER INFO CCR] connected_downstreams]

        set one [ccr_scenario 0 upstream-one-downstream]
        assert_equal 1 [getInfoProperty $one connected_downstreams]
        assert_equal $first [getInfoProperty $one downstream0]
        assert_equal {} [getInfoProperty $one downstream1]
        assert_equal [getInfoProperty $both upstream_replid] [getInfoProperty $one upstream_replid]
        assert_equal $both [ccr_scenario 0 upstream-two-downstreams]
    } {} {needs:debug}

    test "CCR downstream keeps its attachment across a disconnect and drops it on detach" {
        test_defer {R 0 DEBUG CCR-INFO CLEAR}
        test_defer {R 1 DEBUG CCR-INFO CLEAR}
        set live [ccr_scenario 0 downstream-streaming]
        assert_equal downstream [getInfoProperty $live role]
        assert_equal 0 [getInfoProperty $live connected_downstreams]
        assert_equal up [getInfoProperty $live upstream_link_status]
        assert_equal 0 [getInfoProperty $live upstream_topology_age_seconds]
        assert_equal 2 [getInfoProperty $live upstream_node_count]
        set upstream_primary [getInfoProperty $live upstream_source_node_id]
        assert_equal 40 [string length $upstream_primary]
        assert_equal "node_id=$upstream_primary,role=primary,ip=2001:db8::10,port=6379" [getInfoProperty $live upstream_node0]
        assert_match "node_id=a011*,role=replica,ip=2001:db8::11,port=6379" [getInfoProperty $live upstream_node1]
        assert_equal 9180 [getInfoProperty $live downstream_read_repl_offset]
        assert_equal 9100 [getInfoProperty $live downstream_applied_repl_offset]
        assert_equal upstream [getInfoProperty [R 1 CLUSTER INFO CCR] role]
        set replica [ccr_scenario 1 downstream-streaming]
        assert {![regexp -line {^(upstream_(link|source|topology|sync|replid)|downstream_|last_successful)} $replica]}
        set down [ccr_scenario 0 downstream-disconnected]
        foreach field {upstream_shard_id upstream_node_count upstream_node0 upstream_node1} {
            assert_equal [getInfoProperty $live $field] [getInfoProperty $replica $field]
            assert_equal [getInfoProperty $live $field] [getInfoProperty $down $field]
        }
        assert_equal down [getInfoProperty $down upstream_link_status]
        assert_equal 3 [getInfoProperty $down upstream_link_down_since_seconds]
        assert_equal {} [getInfoProperty $down upstream_source_node_id]
        assert_equal 12 [getInfoProperty $down upstream_topology_age_seconds]
        foreach field {upstream_replid downstream_read_repl_offset downstream_applied_repl_offset} {
            assert_equal [getInfoProperty $live $field] [getInfoProperty $down $field]
        }
        assert_equal $live [ccr_scenario 0 downstream-streaming]
        set detached [ccr_scenario 0 downstream-unattached]
        assert_equal "# CCR\r\nrole:downstream\r\nlocal_shard_id:[R 0 CLUSTER MYSHARDID]\r\nconnected_downstreams:0\r\n" $detached
    } {} {needs:debug}

    test "CCR full sync shows transfer progress separately from stream offsets" {
        test_defer {R 0 DEBUG CCR-INFO CLEAR}
        set sync [ccr_scenario 0 downstream-syncing]
        assert_equal -1 [getInfoProperty $sync upstream_topology_age_seconds]
        assert_equal down [getInfoProperty $sync upstream_link_status]
        assert_equal {} [getInfoProperty $sync upstream_source_node_id]
        assert_equal 1 [getInfoProperty $sync upstream_sync_in_progress]
        assert_equal -1 [getInfoProperty $sync last_successful_sync_duration_ms]
        assert_equal 1 [getInfoProperty $sync downstream_read_repl_offset]
        assert_equal 1 [getInfoProperty $sync downstream_applied_repl_offset]
        assert_equal {} [getInfoProperty $sync upstream_replid]
        assert_equal 1048576 [getInfoProperty $sync upstream_sync_total_bytes]
        assert_equal 262144 [getInfoProperty $sync upstream_sync_read_bytes]
        assert_equal 786432 [getInfoProperty $sync upstream_sync_left_bytes]
        assert_equal 25.00 [getInfoProperty $sync upstream_sync_perc]
        assert_equal 0 [getInfoProperty $sync upstream_sync_last_io_seconds_ago]
        set live [ccr_scenario 0 downstream-streaming]
        assert_equal 0 [getInfoProperty $live upstream_sync_in_progress]
        assert_equal {} [getInfoProperty $live upstream_sync_total_bytes]
    } {} {needs:debug}

    test "DEBUG CCR-INFO rejects bad arguments without changing the current scenario and CLEAR restores local state" {
        test_defer {R 0 DEBUG CCR-INFO CLEAR}
        set live [ccr_scenario 0 downstream-streaming]
        assert_error {*unknown*} {R 0 DEBUG CCR-INFO SET unknown}
        assert_error {*wrong number*} {R 0 DEBUG CCR-INFO SET}
        assert_error {*wrong number*} {R 0 DEBUG CCR-INFO CLEAR extra}
        assert_equal $live [R 0 CLUSTER INFO CCR]
        assert_equal OK [R 0 DEBUG CCR-INFO CLEAR]
        set actual [R 0 CLUSTER INFO CCR]
        assert_equal upstream [getInfoProperty $actual role]
        assert_equal [getInfoProperty [R 0 INFO REPLICATION] master_replid] [getInfoProperty $actual upstream_replid]
        assert_equal 0 [getInfoProperty $actual connected_downstreams]
        assert_equal {} [getInfoProperty $actual upstream_shard_id]
    } {} {needs:debug}
}
