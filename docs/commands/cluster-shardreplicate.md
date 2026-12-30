`CLUSTER SHARDREPLICATE <upstream-ip> <upstream-port>` starts replication from
another cluster while the receiving node remains a read-only cluster primary.
**The initial full synchronization replaces the downstream dataset.**

This branch supports experiments on two isolated, single-shard clusters.
Each primary must own all 16384 slots and the downstream must have no other
cluster members. CCR roles are available only through explicit DEBUG fixtures.
Use disposable local servers with `enable-debug-command local`.
The fixtures and attachment are in memory only.
Do not use this setup for production traffic.

## Attach

Pass a numeric IPv4 or IPv6 address and a port from 1 through 65535.
The downstream checks the source's role, shard ID and slot coverage over a
separate connection, using the configured replication credentials if present.
Validation can block the caller for up to `repl-timeout` seconds.
The server continues processing other clients.

`OK` acknowledges startup. Check `upstream_link_status` in `CLUSTER INFO`
and compare the downstream's `downstream_applied_repl_offset` with the
source's `upstream_repl_offset` on the same `upstream_replid` to track catch-up.
Repeating the request revalidates the source without restarting the stream.
Detach before changing endpoints.

The control connection refreshes topology about once per second using
`CLUSTER SHARDS`. Failed checks retain the last verified view.
The data connection retries the original endpoint and verifies its shard
identity and role before requesting partial synchronization.
A gap outside the backlog requires another full synchronization.

## Detach

`CLUSTER SHARDREPLICATE NO ONE` cancels pending validation, stops streaming
and topology refresh, and returns `OK` even if already detached.
The node keeps its data and remains read-only until its test role is cleared.

## Local example

Start two fresh cluster-enabled servers on loopback ports 7000 and 7001
with separate working directories and DEBUG enabled locally.
Run `CLUSTER ADDSLOTSRANGE 0 16383` on each and wait for both to report
`cluster_state:ok` in `CLUSTER INFO`.

```sh
valkey-cli -p 7000 DEBUG SHARDREPLICATE SET upstream
valkey-cli -p 7001 DEBUG SHARDREPLICATE SET downstream
valkey-cli -p 7000 SET example initial
valkey-cli -p 7001 CLUSTER SHARDREPLICATE 127.0.0.1 7000
valkey-cli -p 7001 CLUSTER INFO
# Wait for upstream_link_status:up and the initial value.
valkey-cli -p 7001 GET example
valkey-cli -p 7000 SET example updated
# Wait until GET returns updated before detaching.
valkey-cli -p 7001 GET example
valkey-cli -p 7001 CLUSTER SHARDREPLICATE NO ONE
valkey-cli -p 7000 SET example detached
valkey-cli -p 7001 GET example
```

The last read returns `updated`. Use `DEBUG SHARDREPLICATE CLEAR` on
each node after the experiment to remove its test role.
