`CLUSTER SHARDREPLICATE <upstream-ip> <upstream-port>` attaches a downstream
shard primary to an upstream shard in another Valkey cluster. The downstream
primary serves reads and forwards changes to its local replicas.

Configure `cluster-ccr-role downstream` on every downstream node. Use
`CLUSTER SHARDCOMPARE` to verify matching slot layouts and obtain the upstream
primary endpoint for each downstream shard. Use the configured `primaryuser`
and `primaryauth` for remote validation and replication.

The command returns `OK` when validation completes and replication starts.
The initial full sync replaces the downstream shard's dataset. Use
`CLUSTER INFO CCR` to check the upstream link and compare applied and upstream
offsets for the same replication ID. Repeating an attachment to the same
verified endpoint leaves the stream in place.

The attachment and upstream topology survive restart. A restart without a
verified upstream replication position starts a full sync.

`CLUSTER SHARDREPLICATE NO ONE` stops replication for the receiving shard.
The downstream retains its data and remains read-only until an operator
changes its role to `upstream`. Repeat the detach on each affected shard
before promoting a downstream cluster to accept writes.
