start_multiple_servers 7 {tags {cluster singledb network external:skip} overrides {
    cluster-enabled yes cluster-ping-interval 100 cluster-allow-replica-migration no
    repl-diskless-sync-delay 0
}} {
    set tries [expr {$::valgrind ? 3000 : 300}]
    foreach {first second replica} {0 1 4 2 3 5} {
        R $first cluster addslotsrange 0 8191
        R $second cluster addslotsrange 8192 16383
        R $first cluster meet [srv -$second host] [srv -$second port]
        R $first cluster meet [srv -$replica host] [srv -$replica port]
        wait_for_condition $tries 50 {
            [CI $replica cluster_state] eq "ok" &&
            [R $replica cluster slots] eq [R $first cluster slots]
        } else {fail "Initial cluster topology did not converge"}
        R $replica cluster replicate [R $first cluster myid]
        wait_replica_online [Rn $first]
    }

    R 3 cluster meet [srv -6 host] [srv -6 port]
    wait_for_condition $tries 50 {
        [CI 6 cluster_state] eq "ok" && [R 6 cluster slots] eq [R 3 cluster slots]
    } else {fail "The downstream target replica did not join"}
    R 6 cluster replicate [R 3 cluster myid]
    wait_replica_online [Rn 3]

    test {CCR validates pairing, streams writes and reports the live attachment} {
        set comparison [R 2 cluster shardcompare [srv 0 host] [srv 0 port]]
        assert_equal MATCH [dict get $comparison status]
        foreach node {2 3 5} {R $node config set cluster-ccr-role downstream}
        assert_error {*downstream CCR role on local replica*} {
            R 3 cluster shardreplicate [srv -1 host] [srv -1 port]
        }
        R 6 config set cluster-ccr-role downstream
        assert_error {*do not match*} {R 2 cluster shardreplicate [srv -1 host] [srv -1 port]}
        foreach {local remote} {2 0 3 1} {
            assert_equal OK [R $local cluster shardreplicate [srv -$remote host] [srv -$remote port]]
        }
        assert_equal OK [R 2 cluster shardreplicate [srv 0 host] [srv 0 port]]
        assert_error {READONLY*} {R 2 set "{Qi}:counter" blocked}
        assert_error {*Detach*} {R 2 config set cluster-ccr-role upstream}
        R 0 set "{Qi}:counter" 10
        R 5 readonly
        wait_for_condition $tries 50 {
            ![catch {R 5 get "{Qi}:counter"} value] && $value eq "10" &&
            [getInfoProperty [R 5 cluster info ccr] upstream_shard_id] eq [R 0 cluster myshardid] &&
            [getInfoProperty [R 0 cluster info ccr] connected_downstreams] == 1
        } else {fail "CCR data and topology did not reach the local replica"}
    }

    test {CCR reconnects with a partial sync and keeps its local replica} {
        set partial [getInfoProperty [R 0 info stats] sync_partial_ok]
        set replid [getInfoProperty [R 2 info replication] master_replid]
        assert_equal 1 [R 2 client kill type master]
        R 0 incr "{Qi}:counter"
        wait_for_condition $tries 50 {
            [getInfoProperty [R 0 info stats] sync_partial_ok] > $partial &&
            ![catch {R 5 get "{Qi}:counter"} value] && $value eq "11"
        } else {fail "The stream did not resume by partial sync"}
        assert_equal $replid [getInfoProperty [R 2 info replication] master_replid]
    }

    test {CCR rolls back a failed upstream migration and retains the original owner} {
        test_config_set {R 1} maxmemory 1
        R 0 cluster migrateslots slotsrange 1 2 node [R 1 cluster myid]
        set migration [lindex [R 0 cluster getslotmigrations] 0]
        set id [dict get $migration name]
        wait_for_condition $tries 50 {
            [dict get [lindex [R 0 cluster getslotmigrations] 0] state] eq "failed" &&
            [llength [R 3 cluster getslotmigrations]] &&
            [dict get [lindex [R 3 cluster getslotmigrations] 0] name] eq $id &&
            [dict get [lindex [R 3 cluster getslotmigrations] 0] state] eq "failed"
        } else {fail "The downstream import did not roll back"}
        assert_equal 11 [R 2 get "{Qi}:counter"]
        assert_equal 0 [R 3 cluster countkeysinslot 1]
        assert_error {MOVED 1 *} {R 3 get "{Qi}:counter"}
    }

    test {CCR hands off a migrated slot through the downstream cluster bus} {
        R 6 readonly
        assert_equal 1 [R 0 cluster keyslot "{Qi}:counter"]
        R 0 cluster migrateslots slotsrange 1 2 node [R 1 cluster myid]
        wait_for_condition $tries 50 {
            ![catch {R 3 get "{Qi}:counter"} value] && $value eq "11" &&
            ![catch {R 6 get "{Qi}:counter"} replica_value] && $replica_value eq "11" &&
            [R 2 cluster slots] eq [R 3 cluster slots]
        } else {fail "Downstream slot handoff did not converge"}
        assert_error {MOVED 1 *} {R 2 get "{Qi}:counter"}
        R 1 incr "{Qi}:counter"
        wait_for_condition $tries 50 {
            [R 3 get "{Qi}:counter"] eq "12"
        } else {fail "The migrated key stopped receiving updates"}
    }

    test {CCR follows upstream and downstream local failovers} {
        # Choose a key from the source shard that was outside the migration.
        for {set i 0} {$i < 100} {incr i} {
            set key "failover:$i"
            set slot [R 0 cluster keyslot $key]
            if {$slot > 2 && $slot < 8192} break
        }
        R 4 cluster failover
        wait_for_condition $tries 50 {
            [lindex [R 4 role] 0] eq "master" &&
            [getInfoProperty [R 2 cluster info ccr] upstream_source_node_id] eq [R 4 cluster myid]
        } else {fail "Downstream did not follow the promoted upstream primary"}
        R 5 cluster failover
        wait_for_condition $tries 50 {
            [string match *myself,master* [R 5 cluster nodes]] &&
            [getInfoProperty [R 5 cluster info ccr] upstream_link_status] eq "up"
        } else {fail "Promoted downstream primary did not reconnect"}
        R 4 set $key after-failover
        wait_for_condition $tries 50 {
            [R 5 get $key] eq "after-failover"
        } else {fail "CCR did not resume after failover"}
    }

    test {CCR restores an attachment after a downstream restart and detaches explicitly} {
        R 3 config rewrite
        R 3 cluster saveconfig
        restart_server -3 true false
        R 1 set "{Qi}:counter" 13
        wait_for_condition $tries 50 {
            ![catch {R 3 get "{Qi}:counter"} value] && $value eq "13"
        } else {fail "The restarted shard did not restore its attachment"}
        assert_equal OK [R 3 cluster shardreplicate no one]
        assert_equal OK [R 3 cluster shardreplicate no one]
        assert_equal 13 [R 3 get "{Qi}:counter"]
        assert_error {READONLY*} {R 3 set "{Qi}:counter" 14}
        assert_equal OK [R 3 config set cluster-ccr-role upstream]
        assert_equal OK [R 3 set "{Qi}:counter" 14]
    }
}
