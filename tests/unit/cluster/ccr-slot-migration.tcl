# One-slot CCR prototype for an initially empty pair of clusters, DB 0.
# Valkey performs upstream ASM and the downstream import. Tcl relays the
# two replication streams and carries the local request and grant between servers.
# Run with ./runtest --single unit/cluster/ccr-slot-migration

proc ccr_next_command {stream} {
    while {1} {
        set command [read_from_replication_stream $stream]
        switch [lindex $command 0] {
            ping {continue}
            select {assert_equal 0 [lindex $command 1]}
            "" {fail "Missing replication command"}
            default {return $command}
        }
    }
}

# Feed the target's replication stream to a local import connection. The
# upstream grant only authorizes upstream B. Hold downstream B at the
# failover request until the local owner grants this same migration.
proc ccr_replay_import {stream import id upstream_source local_source} {
    set establish [ccr_next_command $stream]
    assert_equal [list cluster SYNCSLOTS ESTABLISH SOURCE $upstream_source NAME $id SLOTSRANGE 1 1] $establish
    # Each cluster has its own node IDs. Map the paired source, keeping
    # the original job ID and range so both sides refer to the same move.
    lset establish 4 $local_source
    $import {*}$establish
    assert_equal OK [$import read]

    assert_equal OK [R 3 debug slotmigration ccr-import $id]
    assert_error {*not ready*} {R 3 debug slotmigration ccr-request $id}
    while {1} {
        set command [ccr_next_command $stream]
        $import {*}$command
        if {[lrange $command 0 2] eq {cluster SYNCSLOTS FINISH}} {
            return [lindex $command 4]
        }
    }
}

proc ccr_job_state {node id} {
    foreach job [R $node cluster getslotmigrations] {
        if {[dict get $job name] eq $id} {return [dict get $job state]}
    }
    return ""
}

proc ccr_start_migration {key tries} {
    test_config_set {R 0} repl-ping-replica-period 3600
    test_config_set {R 1} repl-ping-replica-period 3600
    set streamA [attach_to_replication_stream_on_connection 0]
    test_defer [list close $streamA]
    set streamB [attach_to_replication_stream_on_connection -1]
    test_defer [list close $streamB]

    assert_equal 1 [R 0 cluster keyslot $key]
    R 0 set $key 10
    R 0 debug slotmigration prevent-pause 1
    test_defer {R 0 debug slotmigration prevent-pause 0}
    R 0 cluster migrateslots slotsrange 1 1 node [R 1 cluster myid]
    set id [dict get [lindex [R 0 cluster getslotmigrations] 0] name]
    wait_for_condition $tries 50 {
        [ccr_job_state 0 $id] eq "waiting-to-pause"
    } else {fail "Upstream snapshot did not finish"}
    return [list $id $streamA $streamB]
}

start_multiple_servers 5 {tags {cluster singledb network external:skip logreqres:skip tls:skip} overrides {
    cluster-enabled yes cluster-ping-interval 100 repl-diskless-sync no
    cluster-allow-replica-migration no
}} {
    set tries [expr {$::valgrind ? 3000 : 300}]
    # Independent clusters with identical slot layouts. Node 4 follows
    # downstream B so we can also observe the local FINISH boundary.
    foreach {source target} {0 1 2 3} {
        R $source cluster addslotsrange 0 8191
        R $target cluster addslotsrange 8192 16383
        R $source cluster meet [srv -$target host] [srv -$target port]
    }
    R 3 cluster meet [srv -4 host] [srv -4 port]
    wait_for_condition $tries 50 {
        [CI 0 cluster_state] eq "ok" && [CI 1 cluster_state] eq "ok" &&
        [CI 2 cluster_state] eq "ok" && [CI 3 cluster_state] eq "ok" && [CI 4 cluster_state] eq "ok" &&
        [R 0 cluster slots] eq [R 1 cluster slots] &&
        [R 2 cluster slots] eq [R 3 cluster slots] && [R 3 cluster slots] eq [R 4 cluster slots]
    } else {fail "Initial slot maps did not converge"}
    R 4 cluster replicate [R 3 cluster myid]
    wait_for_sync [Rn 4] $tries 50
    R 4 readonly

    set key "{Qi}:counter"
    test "CCR discards a hidden import when upstream cancels before the grant" {
        lassign [ccr_start_migration $key $tries] id streamA streamB
        R 2 {*}[ccr_next_command $streamA]
        R 0 cluster cancelslotmigrations
        wait_for_condition $tries 50 {
            [ccr_job_state 0 $id] eq "cancelled" && [ccr_job_state 1 $id] eq "failed"
        } else {fail "Upstream cancellation did not finish"}

        set import [valkey_deferring_client -3]
        test_defer [list $import close]
        assert_equal FAILED [ccr_replay_import $streamB $import $id [R 0 cluster myid] [R 2 cluster myid]]
        wait_for_condition $tries 50 {
            [ccr_job_state 3 $id] eq "failed" && [ccr_job_state 4 $id] eq "failed" &&
            [R 3 cluster countkeysinslot 1] == 0 && [R 4 cluster countkeysinslot 1] == 0
        } else {fail "Downstream rollback did not finish"}
        assert_equal 10 [R 2 get $key]
        assert_error {MOVED 1 *} {R 3 get $key}
    }

    test "CCR slot handoff retries a lost grant without repeating cleanup" {
        lassign [ccr_start_migration $key $tries] id streamA streamB
        R 0 incr $key
        R 0 debug slotmigration prevent-pause 0
        wait_for_condition $tries 50 {
            [ccr_job_state 0 $id] eq "success"
        } else {fail "Upstream handoff did not finish"}
        assert_equal 12 [R 1 incr $key]

        # Stream A carries the original writes. Delay the cleanup until
        # after the grant to exercise independent replication lag.
        R 2 {*}[ccr_next_command $streamA]
        R 2 {*}[ccr_next_command $streamA]
        assert_equal 11 [R 2 get $key]
        test_config_set {R 2} repl-ping-replica-period 3600
        set localStream [attach_to_replication_stream_on_connection -2]
        test_defer [list close $localStream]

        set import [valkey_deferring_client -3]
        test_defer [list $import close]
        assert_equal SUCCESS [ccr_replay_import $streamB $import $id [R 0 cluster myid] [R 2 cluster myid]]
        # A new upstream write arrives while B is waiting for the local grant.
        set update [ccr_next_command $streamB]
        assert_equal [list incr $key] $update
        $import {*}$update
        wait_for_condition $tries 50 {
            ![catch {R 3 debug slotmigration ccr-request $id} request]
        } else {fail "No local handoff request after upstream success"}
        wait_for_ofs_sync [Rn 3] [Rn 4] $tries 50
        assert_equal "failover-requested" [ccr_job_state 3 $id]
        assert_equal "occurring-on-primary" [ccr_job_state 4 $id]
        assert_equal {} [R 3 keys *]
        assert_equal {} [R 4 keys *]

        assert_equal [list $id 1 [R 2 cluster myid] [R 3 cluster myid]] [lrange $request 0 3]
        set stale [lreplace $request 4 4 [expr {[lindex $request 4] + 1}]]
        assert_error {*Stale CCR*} {R 2 debug slotmigration ccr-grant {*}$stale}
        assert_equal 11 [R 2 get $key]
        # Lose the first reply. B must still be hidden, and A cannot serve.
        assert_equal GRANTED [lindex [R 2 debug slotmigration ccr-grant {*}$request] 0]
        assert_error {ASK 1 *} {R 2 get $key}
        assert_error {MOVED 1 *} {R 3 get $key}
        set conflict [lreplace $request 0 0 [string repeat x 40]]
        assert_error {*Conflicting grant*} {R 2 debug slotmigration ccr-grant {*}$conflict}
        set reply [R 2 debug slotmigration ccr-grant {*}$request]
        assert_equal REPLAY [lindex $reply 0]
        assert_equal $request [lrange $reply 1 end]
        assert_error {*Stale CCR*} {R 3 debug slotmigration ccr-claim {*}$stale}

        # A write in another slot bounds the replication check. Only the
        # original deletion should reach A's replicas before that write.
        R 2 set bar marker
        set deletion [ccr_next_command $localStream]
        assert {[lindex $deletion 0] in {del unlink}}
        assert_equal $key [lindex $deletion 1]
        assert_equal {set bar marker} [ccr_next_command $localStream]

        # The only delayed record on stream A is now redundant. It has
        # no migration ID and cannot authorize B to claim the slot.
        set cleanup [ccr_next_command $streamA]
        assert {[lindex $cleanup 0] in {del unlink}}
        assert_equal $key [lindex $cleanup 1]
        assert_equal 0 [R 2 cluster countkeysinslot 1]
        assert_equal "failover-requested" [ccr_job_state 3 $id]
        assert_equal OK [R 3 debug slotmigration ccr-claim {*}[lrange $reply 1 end]]
        wait_for_condition $tries 50 {
            [ccr_job_state 3 $id] eq "success" && [ccr_job_state 4 $id] eq "success" &&
            [R 2 cluster slots] eq [R 3 cluster slots] && [R 3 cluster slots] eq [R 4 cluster slots]
        } else {fail "Downstream slot ownership did not converge"}
        assert_error {MOVED 1 *} {R 2 get $key}
        assert_error {*Stale CCR*} {R 2 debug slotmigration ccr-grant {*}$request}
        assert_equal 12 [R 3 get $key]
        assert_equal 12 [R 4 get $key]
    }
}
