set options {tags {cluster singledb external:skip} overrides {
    cluster-enabled yes cluster-ping-interval 100 repl-diskless-sync-delay 0
}}

start_multiple_servers 6 $options {
    # The replica cluster receives shard replication on node 0 from node 3 in the primary cluster.
    setup_slot_range_cluster {{0 0 8191} {1 8192 16383}} 2
    setup_slot_range_cluster {{3 0 8191} {4 8192 16383}} 5

    test "SHARDREPLICATE rejects unsafe attachments before replacing local data" {
        R 0 set bar original
        assert_error {*SETWRITEMODE READONLY*} {
            R 0 cluster shardreplicate [srv -3 host] [srv -3 port]
        }
        R 1 cluster setwritemode readonly
        wait_for_condition 100 50 {[CI 0 cluster_write_mode] eq "readonly"} else {
            fail "Replica cluster shard primary did not receive the peer's read-only mode"
        }
        foreach candidate {0 1 4 5} {
            # Self, same-cluster peer, wrong slot owner, and a local replica in the primary cluster.
            assert_error {ERR *} {
                R 0 cluster shardreplicate [srv -$candidate host] [srv -$candidate port]
            }
            assert_equal original [R 0 get bar]
        }
        assert_error {ERR *} {R 2 cluster shardreplicate [srv -3 host] [srv -3 port]}
        R 0 cluster setwritemode readwrite
    }

    test "Disconnecting the requester cancels an unaccepted shard attachment" {
        R 0 set bar original
        R 0 cluster setwritemode readonly
        set rd [valkey_deferring_client]
        $rd client id
        set id [$rd read]
        R 3 client pause 10000 all
        $rd cluster shardreplicate [srv -3 host] [srv -3 port]
        wait_for_blocked_clients_count 1
        assert_equal 1 [R 0 client kill id $id]
        $rd close
        R 3 client unpause
        assert_equal OK [R 0 cluster setwritemode readwrite]
        assert_equal original [R 0 get bar]
    }

    test "SHARDREPLICATE NO ONE cancels a pending attachment without replacing local data" {
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        assert_error {ERR *} {R 2 cluster shardreplicate NO ONE}
        R 0 set {pending{bar}} original
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 2] {pending{bar}}
        set replid [s 0 master_replid]
        set local_replica_id [get_field_in_client_info [R 0 client list type replica] id]
        R 0 cluster setwritemode readonly
        set rd [valkey_deferring_client]
        pause_process [srv -3 pid]
        $rd cluster shardreplicate [srv -3 host] [srv -3 port]
        wait_for_blocked_clients_count 1
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        resume_process [srv -3 pid]
        assert_error {ERR *} {$rd read}
        $rd close
        assert_equal $replid [s 0 master_replid]
        assert_equal $local_replica_id [get_field_in_client_info [R 0 client list type replica] id]
        assert_equal original [R 0 get {pending{bar}}]
        assert_error {READONLY *} {R 0 set {pending{bar}} rejected}
        R 0 cluster setwritemode readwrite
    }

    test "SHARDREPLICATE NO ONE cancels an accepted transfer before loading its snapshot" {
        # A disk-backed snapshot cannot be delivered until the child finishes.
        test_config_set {R 3} repl-diskless-sync no
        test_config_set {R 3} rdb-key-save-delay 1000000
        R 3 mset {first{bar}} remote {second{bar}} remote
        R 0 set {first{bar}} local
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 2] {first{bar}}
        set replid [s 0 master_replid]
        set local_replica_id [get_field_in_client_info [R 0 client list type replica] id]
        R 0 cluster setwritemode readonly
        assert_equal OK [R 0 cluster shardreplicate [srv -3 host] [srv -3 port]]
        assert_equal 1 [s -3 rdb_bgsave_in_progress]
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        wait_for_condition 200 50 {![s -3 rdb_bgsave_in_progress]} else {
            fail "Primary cluster did not finish its canceled snapshot"
        }
        assert_equal local [R 0 get {first{bar}}]
        assert_equal local [R 2 get {first{bar}}]
        assert_equal $replid [s 0 master_replid]
        assert_equal $local_replica_id [get_field_in_client_info [R 0 client list type replica] id]
        R 0 cluster setwritemode readwrite
    }

    test "SHARDREPLICATE NO ONE preserves local replicas and read-only mode across restart" {
        set slots [R 0 cluster slots]
        R 3 set {detach{bar}} original
        wait_for_condition 100 50 {[CI 1 cluster_write_mode_version] eq [CI 0 cluster_write_mode_version]} else {
            fail "Shard primaries in the replica cluster did not converge before the mode change"
        }
        R 1 cluster setwritemode readonly
        set version [CI 1 cluster_write_mode_version]
        wait_for_condition 100 50 {[CI 0 cluster_write_mode_version] eq $version} else {
            fail "Replica cluster shard primary did not receive the cluster-wide read-only mode"
        }
        assert_equal OK [R 0 cluster shardreplicate [srv -3 host] [srv -3 port]]
        wait_for_value_to_propagate_to_replica [Rn 3] [Rn 2] {detach{bar}}
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        assert_equal $version [CI 0 cluster_write_mode_version]
        R 3 set {detach{bar}} changed
        wait_for_value_to_propagate_to_replica [Rn 3] [Rn 5] {detach{bar}}
        wait_for_condition 100 50 {![string match {*type=shard-replica*} [R 3 info replication]]} else {
            fail "Primary cluster still reports the detached replica cluster connection"
        }
        wait_for_condition 100 50 {
            [s -2 master_link_status] eq "up" && [R 0 cluster slots] eq $slots
        } else {
            fail "Local replica did not reconnect to the original shard"
        }
        assert_equal master [lindex [R 0 role] 0]
        assert_equal original [R 0 get {detach{bar}}]
        assert_equal original [R 2 get {detach{bar}}]
        assert_error {READONLY *} {R 0 set {detach{bar}} rejected}
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        R 0 save
        restart_server 0 true false
        wait_for_cluster_state ok
        assert_equal readonly [CI 0 cluster_write_mode]
        assert_equal original [R 0 get {detach{bar}}]
        R 1 cluster setwritemode readwrite
        set version [CI 1 cluster_write_mode_version]
        wait_for_condition 100 50 {[CI 0 cluster_write_mode_version] eq $version} else {
            fail "Detached shard primary did not receive the peer's read-write mode"
        }
        R 0 set {local{bar}} independent
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 2] {local{bar}}

        # Reattachment must replace the locally divergent dataset.
        R 0 cluster setwritemode readonly
        assert_equal OK [R 0 cluster shardreplicate [srv -3 host] [srv -3 port]]
        wait_for_value_to_propagate_to_replica [Rn 3] [Rn 2] {detach{bar}}
        assert_equal 0 [R 0 exists {local{bar}}]
        assert_equal 0 [R 2 exists {local{bar}}]

        # A dropped source connection must resync without changing the local shard.
        assert_equal 1 [R 0 client kill type master]
        R 3 set {detach{bar}} reconnected
        wait_for_condition 200 50 {
            [replica_value_matches_or_is_loading [Rn 0] {detach{bar}} reconnected] &&
            [replica_value_matches_or_is_loading [Rn 2] {detach{bar}} reconnected]
        } else {
            fail "The source link did not recover and forward the new value to the local replica"
        }
        assert_equal $slots [R 0 cluster slots]
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        R 0 cluster setwritemode readwrite
    }

    test "A peer enabling writes during the initial snapshot preserves destination data" {
        test_config_set {R 3} repl-diskless-sync no
        test_config_set {R 3} rdb-key-save-delay 1000000
        R 3 mset {mode-change{bar}} source {second{bar}} remote
        R 0 set {mode-change{bar}} local
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 2] {mode-change{bar}}
        R 1 cluster setwritemode readonly
        wait_for_condition 100 50 {[CI 0 cluster_write_mode] eq "readonly"} else {
            fail "Read-only mode did not reach the destination primary"
        }
        assert_equal OK [R 0 cluster shardreplicate [srv -3 host] [srv -3 port]]
        assert_equal 1 [s -3 rdb_bgsave_in_progress]
        R 1 cluster setwritemode readwrite
        wait_for_condition 100 50 {[CI 0 cluster_write_mode] eq "readwrite"} else {
            fail "Read-write mode did not reach the destination primary"
        }
        # Wait for the attempted load before checking the previously stored value.
        wait_for_log_messages 0 {"*Refusing to load a shard snapshot*"} 0 300 50
        assert_equal local [R 0 get {mode-change{bar}}]
        assert_equal local [R 2 get {mode-change{bar}}]
        R 0 cluster shardreplicate NO ONE
    }

    test "SHARDREPLICATE serves the primary cluster snapshot and later writes in the replica cluster" {
        R 3 set {before{bar}} snapshot
        R 4 set foo other-shard
        R 0 set bar stale
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 2] bar
        R 0 cluster setwritemode readonly
        assert_equal OK [R 0 cluster shardreplicate [srv -3 host] [srv -3 port]]
        wait_for_condition 200 50 {
            [replica_value_matches_or_is_loading [Rn 0] {before{bar}} snapshot] &&
            [replica_value_matches_or_is_loading [Rn 2] {before{bar}} snapshot]
        } else {
            fail "Snapshot did not reach both shard members in the replica cluster"
        }
        assert_equal up [s 0 shard_source_link_status]
        assert_equal [srv -3 host] [s 0 shard_source_host]
        assert_equal [srv -3 port] [s 0 shard_source_port]
        assert_match {*type=shard-replica*} [R 3 info replication]
        assert_equal 0 [R 0 exists bar]
        assert_equal 0 [R 2 exists bar]
        assert_equal {} [R 1 get foo]
        foreach shard_primary {0 3} local_replica {2 5} {
            assert_equal master [lindex [R $shard_primary role] 0]
            assert_equal master [s -$shard_primary role]
            assert_equal slave [lindex [R $local_replica role] 0]
            assert_equal [srv -$shard_primary port] [lindex [R $local_replica role] 2]
            assert_equal [R $shard_primary cluster myid] [dict get [cluster_get_myself $local_replica] slaveof]
            assert_equal 3 [CI $shard_primary cluster_known_nodes]
            assert_equal 2 [CI $shard_primary cluster_size]
        }
        assert_error {READONLY *} {R 0 set bar rejected}
        set version [CI 0 cluster_write_mode_version]
        wait_for_condition 100 50 {
            [CI 1 cluster_write_mode_version] eq $version && [CI 2 cluster_write_mode_version] eq $version
        } else {
            fail "Replica cluster did not converge on the requested read-only mode"
        }
        R 1 cluster setwritemode readwrite
        set version [CI 1 cluster_write_mode_version]
        wait_for_condition 100 50 {
            [CI 0 cluster_write_mode_version] eq $version && [CI 0 cluster_write_mode] eq "readwrite"
        } else {
            fail "Peer's read-write request did not propagate"
        }
        # The attachment itself must fence writes regardless of the ordinary replica setting.
        test_config_set {R 0} replica-read-only no
        assert_error {READONLY *} {R 0 set bar rejected}
        R 3 multi
        R 3 del {before{bar}}
        R 3 rpush bar one two
        assert_equal {1 2} [R 3 exec]
        # WAIT must count only the local replica in the primary cluster.
        assert_equal 1 [R 3 wait 1 5000]
        assert_equal 1 [R 3 wait 2 100]
        assert_equal 1 [llength [lindex [R 3 role] 2]]
        wait_for_condition 200 50 {
            [R 0 lrange bar 0 -1] eq {one two} && [R 2 lrange bar 0 -1] eq {one two} &&
            [R 5 lrange bar 0 -1] eq {one two}
        } else {
            fail "Incremental updates did not reach the replica cluster shard primary and both local replicas"
        }
        assert_equal 0 [R 0 exists {before{bar}}]
        # FLUSHSLOT carries a slot number instead of a key. Apply it from the
        # source on the same stream and forward it to our own replica.
        set slot [R 3 cluster keyslot bar]
        set source_client [get_field_in_client_info [R 0 client list type master] id]
        assert_error {READONLY *} {R 0 cluster flushslot $slot}
        assert_equal OK [R 3 cluster flushslot $slot]
        R 3 set {after-flush{bar}} marker
        wait_for_value_to_propagate_to_replica [Rn 3] [Rn 2] {after-flush{bar}}
        assert_equal 0 [R 0 exists bar]
        assert_equal 0 [R 2 exists bar]
        assert_equal $source_client [get_field_in_client_info [R 0 client list type master] id]
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        assert_equal $version [CI 0 cluster_write_mode_version]
        assert_equal OK [R 0 set bar independent]
    }

    test "Shard replication cannot attach over a SETSLOT waiting for local replica ACKs" {
        R 0 cluster setwritemode readonly
        foreach node {0 3} local_replica {2 5} peer {1 4} {
            set request [valkey_deferring_client [expr {-$node}]]
            set replica_pid [srv -$local_replica pid]
            pause_process $replica_pid
            try {
                $request cluster setslot 0 migrating [R $peer cluster myid] timeout 10000
                wait_for_blocked_clients_count 1 100 10 [expr {-$node}]
                assert_error {ERR *} {R 0 cluster shardreplicate [srv -3 host] [srv -3 port]}
            } finally {
                resume_process $replica_pid
            }
            assert_equal OK [$request read]
            $request close
            assert_equal OK [R $node cluster setslot 0 stable]
        }
        R 0 cluster setwritemode readwrite
    }

    test "Live shard replication rejects topology changes on its endpoints until detach" {
        R 0 cluster setwritemode readonly
        assert_equal OK [R 0 cluster shardreplicate [srv -3 host] [srv -3 port]]
        R 3 set {topology{bar}} before
        wait_for_value_to_propagate_to_replica [Rn 3] [Rn 0] {topology{bar}}
        set primary_cluster_link [get_field_in_client_info [R 0 client list type master] id]
        assert_not_equal {} $primary_cluster_link

        foreach endpoint {0 3} peer {1 4} {
            set peer_id [R $peer cluster myid]
            set endpoint_id [R $endpoint cluster myid]
            set detach_error {*CLUSTER SHARDREPLICATE NO ONE*}
            assert_error $detach_error {R $endpoint cluster meet [srv -$peer host] [srv -$peer port]}
            assert_error $detach_error {R $endpoint cluster forget $peer_id}
            assert_error $detach_error {R $endpoint cluster replicate $peer_id}
            assert_error $detach_error {R $endpoint cluster reset soft}
            assert_equal $endpoint_id [R $endpoint cluster myid]
            assert_not_equal {} [cluster_get_node_by_id $endpoint $peer_id]
            assert_equal master [lindex [R $endpoint role] 0]

            # A different shard in the same cluster has no live attachment of its own.
            assert_equal OK [R $peer cluster meet [srv -$endpoint host] [srv -$endpoint port]]
        }

        R 3 set {topology{bar}} after
        wait_for_value_to_propagate_to_replica [Rn 3] [Rn 0] {topology{bar}}
        assert_equal $primary_cluster_link [get_field_in_client_info [R 0 client list type master] id]
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        wait_for_condition 100 50 {![string match {*type=shard-replica*} [R 3 info replication]]} else {
            fail "Primary cluster still reports the detached replica cluster connection"
        }
        foreach endpoint {0 3} peer {1 4} {
            assert_equal OK [R $endpoint cluster meet [srv -$peer host] [srv -$peer port]]
        }
        R 0 cluster setwritemode readwrite
    }

    test "Shard replication rejects slot migrations on both ends until detach" {
        R 0 cluster setwritemode readonly
        assert_equal OK [R 0 cluster shardreplicate [srv -3 host] [srv -3 port]]
        R 3 set {migration{bar}} before
        wait_for_value_to_propagate_to_replica [Rn 3] [Rn 0] {migration{bar}}
        set primary_cluster_link [get_field_in_client_info [R 0 client list type master] id]
        assert_not_equal {} $primary_cluster_link
        set detach_error {*CLUSTER SHARDREPLICATE NO ONE*}

        foreach node {0 3} peer {1 4} {
            set peer_id [R $peer cluster myid]
            set slots [dict get [cluster_get_myself $node] slots]
            foreach command [list [list setslot 0 migrating $peer_id] \
                                  [list setslot 8192 importing $peer_id] \
                                  [list setslot 0 node $peer_id] {setslot 0 stable} \
                                  {addslots 0} {delslots 0} {addslotsrange 0 1} \
                                  {delslotsrange 0 1} flushslots \
                                  [list migrateslots slotsrange 0 0 node $peer_id] \
                                  [list syncslots establish source $peer_id name $peer_id slotsrange 8192 8192]] {
                assert_error $detach_error {R $node cluster {*}$command}
            }
            assert_equal $slots [dict get [cluster_get_myself $node] slots]
            assert_equal {} [R $node cluster getslotmigrations]
            assert_error {*No migrations ongoing*} {R $node cluster cancelslotmigrations}

            # The other shard learns of the target's CCR link at ESTABLISH.
            assert_equal OK [R $peer cluster migrateslots slotsrange 8192 8192 node [R $node cluster myid]]
            wait_for_condition 100 50 {
                [dict get [lindex [R $peer cluster getslotmigrations] 0] state] eq "failed"
            } else {fail "Export to the attached shard did not fail"}
            assert_match $detach_error [dict get [lindex [R $peer cluster getslotmigrations] 0] message]
            assert_equal {} [R $node cluster getslotmigrations]
        }
        R 3 set {migration{bar}} after
        wait_for_value_to_propagate_to_replica [Rn 3] [Rn 2] {migration{bar}}
        assert_equal after [R 0 get {migration{bar}}]
        assert_equal $primary_cluster_link [get_field_in_client_info [R 0 client list type master] id]
        assert_equal OK [R 0 cluster shardreplicate NO ONE]
        wait_for_condition 100 50 {![string match {*type=shard-replica*} [R 3 info replication]]} else {
            fail "Primary cluster still reports the detached replica cluster connection"
        }
        R 0 cluster setwritemode readwrite
        foreach node {0 3} peer {1 4} {
            set peer_id [R $peer cluster myid]
            assert_equal OK [R $node cluster setslot 0 migrating $peer_id]
            assert_equal OK [R $node cluster setslot 0 stable]
            assert_equal OK [R $node cluster migrateslots slotsrange 0 0 node $peer_id]
            wait_for_condition 200 50 {
                [dict get [lindex [R $node cluster getslotmigrations] 0] state] eq "success"
            } else {fail "Slot migration did not complete after detach"}
        }
    }
}

start_multiple_servers 4 $options {
    setup_slot_range_cluster {{0 0 16383}}
    setup_slot_range_cluster {{1 0 16383}} 3
    setup_slot_range_cluster {{2 0 16383}}

    test "Shard replication can fan out from a shard primary but cannot form a chain" {
        # The destination has a local replica and the source has none.
        assert_equal ALIGNED [dict get [R 1 cluster slottopology [srv 0 port]] status]
        R 0 set bar source
        R 1 cluster setwritemode readonly
        assert_equal OK [R 1 cluster shardreplicate [srv 0 port]]
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 1] bar
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 3] bar

        R 0 cluster setwritemode readonly
        assert_error {*already serves a replica cluster*} {
            R 0 cluster shardreplicate [srv -2 host] [srv -2 port]
        }
        assert_equal OK [R 0 cluster setwritemode readwrite]

        R 2 set bar preserved
        R 2 cluster setwritemode readonly
        assert_error {*primary cluster topology*} {R 2 cluster shardreplicate [srv -1 host] [srv -1 port]}
        assert_equal preserved [R 2 get bar]
        assert_equal OK [R 2 cluster shardreplicate [srv 0 host] [srv 0 port]]
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 2] bar

        assert_equal OK [R 1 cluster shardreplicate NO ONE]
        R 0 set bar updated
        wait_for_value_to_propagate_to_replica [Rn 0] [Rn 2] bar
        assert_equal source [R 1 get bar]
        assert_equal OK [R 2 cluster shardreplicate NO ONE]
    }
}

start_multiple_servers 5 $options {
    setup_slot_range_cluster {{0 0 8191} {1 8192 16383}}
    setup_slot_range_cluster {{2 0 8191} {3 8192 12000} {4 12001 16383}}

    test "SHARDREPLICATE rejects unequal shard counts even when the endpoint owns identical slots" {
        R 0 set bar preserved
        R 2 set bar foreign
        R 0 cluster setwritemode readonly
        assert_error {*primary cluster topology*} {R 0 cluster shardreplicate [srv -2 host] [srv -2 port]}
        assert_equal preserved [R 0 get bar]
    }
}

# Both single-shard primaries own every slot, but a snapshot must also fit
# the replica cluster's configured database range.
set primary_cluster_options $options
dict lappend primary_cluster_options overrides cluster-databases 2
set replica_cluster_options $options
dict lappend replica_cluster_options overrides cluster-databases 1
start_server $primary_cluster_options {
    start_server $replica_cluster_options {
        setup_slot_range_cluster {{0 0 16383}}
        setup_slot_range_cluster {{1 0 16383}}
        test "SHARDREPLICATE rejects incompatible database counts before full sync" {
            R 0 set bar preserved
            R 0 cluster setwritemode readonly
            assert_error {*primary cluster topology*} {R 0 cluster shardreplicate [srv -1 host] [srv -1 port]}
            assert_equal preserved [R 0 get bar]
        }
    }
}
