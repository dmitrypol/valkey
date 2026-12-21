start_server {tags {external:skip standalone}} {
    test "Standalone CCR role defaults to upstream and rejects runtime changes atomically" {
        assert_equal {cluster-ccr-role upstream} [r config get cluster-ccr-role]
        set timeout [lindex [r config get timeout] 1]
        foreach role {upstream downstream} {
            assert_error {*outside cluster mode*} {
                r config set timeout [expr {$timeout + 1}] cluster-ccr-role $role
            }
            assert_equal $timeout [lindex [r config get timeout] 1]
            assert_equal {cluster-ccr-role upstream} [r config get cluster-ccr-role]
        }
    }

    test "Invalid CCR role prevents startup even outside cluster mode" {
        assert_error {*must be one of*upstream*downstream*} {
            exec $::VALKEY_SERVER_BIN --port 0 --cluster-ccr-role invalid 2>@1
        }
    }
}

start_server {tags {external:skip standalone} overrides {cluster-ccr-role downstream}} {
    test "Standalone startup accepts downstream without restricting writes" {
        assert_equal {cluster-ccr-role downstream} [r config get cluster-ccr-role]
        assert_error {*outside cluster mode*} {r config set cluster-ccr-role downstream}
        assert_equal OK [r set key value]
        r del key
    }
}

start_cluster 2 0 {tags {cluster external:skip}} {
    test "CCR role is node-local, idempotent and persisted by CONFIG REWRITE" {
        assert_equal {cluster-ccr-role upstream} [R 0 config get cluster-ccr-role]
        assert_error {*must be one of*upstream*downstream*} {R 0 config set cluster-ccr-role none}
        test_config_set {R 0} cluster-ccr-role downstream
        assert_equal OK [R 0 config set cluster-ccr-role downstream]
        assert_equal {cluster-ccr-role downstream} [R 0 config get cluster-ccr-role]
        assert_equal {cluster-ccr-role upstream} [R 1 config get cluster-ccr-role]
        assert_equal OK [R 0 config rewrite]
        assert_match {*cluster-ccr-role downstream*} [exec cat [srv 0 config_file]]
        assert_equal OK [R 0 config set cluster-ccr-role upstream]
        R 0 config rewrite
    }

    test "Unfinished manual slot migration prevents switching either node to downstream" {
        R 0 cluster setslot 0 migrating [R 1 cluster myid]
        test_defer {R 0 cluster setslot 0 stable}
        R 1 cluster setslot 0 importing [R 0 cluster myid]
        test_defer {R 1 cluster setslot 0 stable}
        foreach node {0 1} {
            assert_error {ERR CONFIG SET failed (possibly related to argument 'cluster-ccr-role') - Cannot switch to downstream while a slot migration is active.} {
                R $node config set cluster-ccr-role downstream
            }
            assert_equal {cluster-ccr-role upstream} [R $node config get cluster-ccr-role]
        }
    }

    test "Downstream permits reads but rejects direct, scripted and transactional writes" {
        R 0 set bar original
        test_defer {R 0 del bar}
        set client [valkey_client]
        test_defer [list $client close]
        $client multi
        $client set bar queued
        test_config_set {R 0} cluster-ccr-role downstream
        assert_error {*READONLY*downstream*} {$client exec}
        foreach cmd {{set bar new} {del bar} {expire bar 1} {lpop bar} {flushall} {flushdb}
                     {restore bar 0 invalid} {migrate localhost 1 bar 0 100}
                     {eval {return redis.call('set',KEYS[1],'new')} 1 bar}} {
            assert_error {READONLY*downstream*} {R 0 {*}$cmd}
        }
        assert_equal original [R 0 get bar]
        assert_equal original [R 0 eval_ro {return redis.call('get',KEYS[1])} 1 bar]
        R 0 multi
        R 0 get bar
        assert_equal original [R 0 exec]
    }

    test "Downstream uses function write flags and allows read-only functions" {
        R 0 function load {#!lua name=ccr
            server.register_function('writer', function(keys, args) return 1 end)
            server.register_function{function_name='reader', flags={'no-writes'},
                                     callback=function(keys, args) return 2 end}
        }
        test_defer {R 0 function delete ccr}
        test_config_set {R 0} cluster-ccr-role downstream
        assert_error {READONLY*downstream*} {R 0 fcall writer 1 bar}
        assert_equal 2 [R 0 fcall reader 1 bar]
    }

    test "A role switch inside EXEC fences subsequent writes in the same transaction" {
        test_defer {R 0 config set cluster-ccr-role upstream}
        R 0 multi
        R 0 config set cluster-ccr-role downstream
        R 0 set bar queued
        assert_error {*READONLY*downstream*} {R 0 exec}
        assert_equal 0 [R 0 exists bar]
    }

    test "A postponed write is checked again when the client resumes" {
        set rd [valkey_deferring_client]
        test_defer [list $rd close]
        R 0 client pause 60000 write
        test_defer {R 0 client unpause}
        $rd set bar postponed
        wait_for_blocked_clients_count 1
        test_config_set {R 0} cluster-ccr-role downstream
        R 0 client unpause
        assert_error {READONLY*downstream*} {$rd read}
        assert_equal 0 [R 0 exists bar]
    }

    test "Downstream blocks slot changes and reset while allowing diagnostics" {
        test_config_set {R 0} cluster-ccr-role downstream
        foreach cmd {{addslots 0} {addslotsrange 0 1} {delslots 0} {delslotsrange 0 1}
                     {flushslots} {setslot 0 stable} {migrateslots slotsrange 0 1}
                     {cancelslotmigrations} {syncslots establish} {reset soft} {reset hard}} {
            assert_error {*downstream CCR node*} {R 0 cluster {*}$cmd}
        }
        assert_match {*cluster_state:ok*} [R 0 cluster info]
        assert_equal {} [R 0 cluster getslotmigrations]
        assert_error {*Unknown node*} {R 0 cluster forget aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa}
    }

    test "Active atomic exports and imports prevent role changes until cancellation" {
        R 0 debug slotmigration prevent-pause 1
        test_defer {R 0 debug slotmigration prevent-pause 0}
        R 0 cluster migrateslots slotsrange 0 0 node [R 1 cluster myid]
        test_defer_fail {R 0 cluster cancelslotmigrations}
        set attempts [expr {$::valgrind ? 1000 : 100}]
        wait_for_condition $attempts 100 {
            [dict get [lindex [R 0 cluster getslotmigrations] 0] state] eq "waiting-to-pause"
        } else {
            fail "Slot export did not reach waiting-to-pause"
        }
        foreach node {0 1} {
            assert_error {*Cannot switch to downstream while a slot migration is active.} {
                R $node config set cluster-ccr-role downstream
            }
            assert_equal {cluster-ccr-role upstream} [R $node config get cluster-ccr-role]
        }
        R 0 cluster cancelslotmigrations
        wait_for_condition $attempts 100 {
            [dict get [lindex [R 1 cluster getslotmigrations] 0] state] eq "failed"
        } else {
            fail "Slot import did not stop after cancellation"
        }
        test_config_set {R 0} cluster-ccr-role downstream
        test_config_set {R 1} cluster-ccr-role downstream
    }
}

start_cluster 1 1 {tags {cluster external:skip}} {
    test "Downstream replicas still apply replicated writes and reject reset" {
        test_config_set {R 1} cluster-ccr-role downstream
        R 0 set bar replicated
        test_defer {R 0 del bar}
        wait_for_ofs_sync [Rn 0] [Rn 1]
        R 1 readonly
        assert_equal replicated [R 1 get bar]
        assert_error {*downstream CCR node*} {R 1 cluster reset}
        assert_equal replicated [R 1 get bar]
    }
}

start_cluster 1 0 {tags {cluster external:skip} overrides {appendonly yes}} {
    test "Restart restores the downstream role and replays earlier writes from AOF" {
        R 0 set bar persisted
        test_defer {R 0 config set cluster-ccr-role upstream; R 0 config rewrite; R 0 del bar}
        R 0 config set cluster-ccr-role downstream
        R 0 config rewrite
        restart_server 0 true false
        wait_for_cluster_state ok
        assert_equal {cluster-ccr-role downstream} [R 0 config get cluster-ccr-role]
        assert_equal persisted [R 0 get bar]
        assert_error {READONLY*downstream*} {R 0 set bar rejected}
    }
}
