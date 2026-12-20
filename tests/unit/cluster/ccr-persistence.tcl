proc ccr_encode {json} {
    set encoded ""
    foreach byte [split $json ""] {
        if {[regexp {^[a-zA-Z0-9_.-]$} $byte]} {
            append encoded $byte
        } else {
            append encoded [format "%%%02X" [scan $byte %c]]
        }
    }
    return $encoded
}

tags {external:skip cluster singledb} {
    set dir [file normalize [tmpdir ccr]]
    set path [file join $dir nodes.conf]
    set local [string repeat a 40]
    set peer [string repeat b 40]
    set plain [string repeat c 40]
    set idle [string repeat 3 40]
    set empty [ccr_encode {{"downstreams":[]}}]
    set primary [format {{"node-id":"%s","role":"primary","ip":"2001:db8:1::10","port":6379}} [string repeat d 40]]
    set replica [format {{"port":6380,"ip":"127.0.0.1","role":"replica","node-id":"%s"}} [string repeat e 40]]
    set shard [format {{"shard-id":"%s","nodes":[%s]}} [string repeat f 40] $primary]
    set other [string map [list [string repeat f 40] [string repeat 1 40] [string repeat d 40] [string repeat 2 40]] $shard]
    set up [format {{"upstream":{"nodes":[%s,%s],"shard-id":"%s"}}} $replica $primary [string repeat f 40]]
    set down [format {{"downstreams":[%s,%s]}} $other $shard]

    test "CCR survives save and reload independently on local and remote rows" {
        write_file $path "$local 127.0.0.1:0@6379,,ccr=[ccr_encode $up] myself,master - 0 0 1 connected 0-16383
$peer :0@0,peer.example,ccr=[ccr_encode $down] master,noaddr - 0 0 2 disconnected
$idle :0@0,,ccr=$empty master,noaddr - 0 0 4 disconnected
$plain :0@0,,shard-id=$plain master,noaddr - 0 0 3 disconnected
vars currentEpoch 4 lastVoteEpoch 0\n"
        start_server [list overrides [list cluster-enabled yes cluster-config-file $path]] {
            for {set pass 0} {$pass < 2} {incr pass} {
                if {$pass} {restart_server 0 true false}
                assert_equal OK [r cluster saveconfig]
                assert_no_match "*ccr=*" [r cluster nodes]
                set rows [dict create]
                foreach line [split [read_file $path] "\n"] {
                    dict set rows [lindex $line 0] [lindex $line 1]
                }
                assert_match "*,,ccr=[ccr_encode $up],*" [dict get $rows $local]
                assert_match "*,peer.example,ccr=[ccr_encode $down],*" [dict get $rows $peer]
                assert_match "*,,ccr=$empty,*" [dict get $rows $idle]
                assert_no_match "*ccr=*" [dict get $rows $plain]
            }
            r cluster reset soft
            r cluster saveconfig
            assert_no_match "*ccr=*" [read_file $path]
        }
    }

    test "CCR rejects invalid encoding, duplicate fields and invalid topologies at startup" {
        # Exceed the encoded limit with otherwise valid, distinct shards.
        set shards {}
        for {set i 0} {$i < 300} {incr i} {
            lappend shards [string map [list [string repeat f 40] [format %040x $i] \
                                            [string repeat d 40] [format %040x [expr {300 + $i}]]] $shard]
        }
        set oversized [ccr_encode [format {{"downstreams":[%s]}} [join $shards ,]]]
        assert {[string length $oversized] > 65536}
        set invalid [list "ccr=%GG" "ccr=$empty%" "ccr=$empty%00" "ccr=$empty,ccr=$empty" \
                         "ccr1=$empty" "CCR=$empty" "ccr=$oversized"]
        foreach json [list [string map {6379 65536} $up] [string map {127.0.0.1 invalid} $up] \
                          [string map [list [string repeat d 40] short] $up] \
                          [string map {replica primary} $up] [string map [list $other $shard] $down] \
                          [string map [list [string repeat e 40] [string repeat d 40]] $up] \
                          [string map [list {"port":6380} {"port":6380,"port":6381}] $up]] {
            lappend invalid "ccr=[ccr_encode $json]"
        }
        set case 0
        foreach field $invalid {
            write_file $path "$local 127.0.0.1:0@6379,,$field myself,master - 0 0 1 connected 0-16383\n"
            set log [file join $dir invalid-[incr case].log]
            write_file $log ""
            set pid [exec $::VALKEY_SERVER_BIN --port 0 --unixsocket [file join $dir ccr.sock] \
                         --dir $dir --cluster-enabled yes --cluster-config-file $path \
                         --use-exit-on-panic yes --logfile $log &]
            wait_for_condition [expr {$::valgrind ? 1000 : 100}] 100 {
                [string match "*corrupted cluster config file*" [read_file $log]]
            } else {
                catch {exec kill -9 $pid}
                fail "Expected corrupt config for [string range $field 0 100]"
            }
        }
    }
}
