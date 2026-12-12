# Cross-cluster replication for sharded Valkey

Design for https://github.com/valkey-io/valkey/issues/3066.

## Definitions

| Term | Definition |
|---|---|
| Cross-cluster replication (CCR) | Asynchronous replication between independent Valkey clusters, using a separate stream for each paired upstream and downstream shard. |
| Upstream cluster | Cluster whose shards send replication streams to one or more downstream clusters. |
| Downstream cluster | The cluster whose shards connect to an upstream cluster and apply its replication streams. |
| Upstream shard | The shard whose primary supplies a CCR stream. It can supply a separate stream to a paired shard in each downstream cluster. |
| Downstream shard | The shard whose primary follows one upstream shard, applies its CCR stream, and replicates the resulting data to its local replicas. |
| Shard pair | An upstream shard and its corresponding shard in one downstream cluster. Their slot ranges must align before attachment. Each retains its own shard ID. |
| Cluster gossip | Used to share cluster state over local cluster bus. CCR leaves this behavior unchanged. Gossip stays within each cluster and never crosses the upstream–downstream boundary. |
| Primary | The node that replicates data to its local replicas. A downstream primary retains this role while applying an upstream stream.  It cannot accept local writes or manage slots. |
| Replica | A node that follows the primary of its own shard and can be promoted to primary during an intra-cluster failover. |
| Write mode | The shard-local setting that controls whether the primary accepts client writes. A read-only downstream primary continues applying its upstream stream. |
| Shard ID | The identifier for a shard. It stays the same when a different node becomes the shard’s primary. |
| Node ID | The identifier for an individual node. It stays with the node when its role changes between primary and replica. |
| Slot range | Sequence of hash slots identified by its first and last slot, both inclusive. |
| Source shard | In a slot migration, the shard that gives up ownership of a slot range. |
| Target shard | In a slot migration, the shard in the same cluster that takes ownership of the range from the source shard. |
| CCR stream | The flow of replication data from an upstream shard primary to its paired downstream shard primary. |
| CCR attachment | Relationship that identifies which upstream shard a downstream shard follows. It persists across temporary disconnects. |
| CCR attach | Establishing an attachment after validating the shard pair and starting synchronization. An initial full synchronization replaces the downstream shard’s existing data. |
| CCR reconnect | Restoring the stream under an existing attachment after a disconnect or node failover. The downstream attempts to resume from its last applied replication offset. |
| CCR detach | Ending an attachment and stopping reconnect attempts while preserving the downstream shard’s applied data and write mode. Might happen while the upstream is unreachable. |
| CCR reattach | Creating a fresh attachment after an explicit detach. The downstream shard can follow its previous upstream shard or a different one. |
| Shard failover | A local replica becomes primary for its shard within the same cluster. |
| CCR failover | A disaster recovery process where the downstream cluster is promoted to no longer accept CCR stream and accept local writes.  Usually happens when upstream cluster becomes unavailable.  Due to async replication there may be small data loss. |
| CCR switchover | A planned switch between clusters. The control plane fences upstream writes, waits for every downstream shard to catch up, detaches the downstream shards, and enables writes there. It then establishes CCR in the reverse direction. |

This design adds commands for pairing and inspection, and a protocol for moving a slot over replication while the two replication streams can lag independently. 

![Shards A, B, and C replicate to their local replicas and paired downstream primaries. Bidirectional gossip arrows stay inside each cluster.](upstream-and-downstream-shard-replication.png)

Each upstream primary feeds its local replicas using ordinary in-cluster replication and separately sends a CCR stream to its paired downstream primary.
Each downstream primary feeds its own local replicas. 

## CCR attachment

Both clusters must have the same number of participating shards and the same slot ranges.
Local replica counts may differ.
Each shard keeps its native ID and both upstream and downstream record paired shard IDs.  
Each upstream shard can pair with one shard in several downstream clusters, and the control plane coordinates attachment and verifies that every intended shard pair is attached.
Matching slot check within a cluster prevents pairing two shards in the same downstream cluster to one upstream shard.
Because shards attach independently, one upstream shard can be paired with its intended downstream shard while another is still unpaired or paired with a shard in a different downstream cluster.
Before declaring setup complete, the control plane must verify that every participating upstream shard is paired with its intended counterpart in the intended downstream cluster.

## What each side owns

Valkey enforces shard write mode, validates peer shards, reconnects streams and owns each local slot map.
The operator or control plane provisions the clusters, prepares their slot layouts, authorizes attachment and chooses when to reverse CCR.
Cluster-bus traffic stays within each cluster.

## CCR authentication

The downstream uses the **same ACL user** for replication stream, slot to shard checks and shard discovery.
The examples call this user `ccr-repl-user`.
Provision it on every node in every cluster.  

| Operation | Who connects and which commands run |
| --- | --- |
| Compare clusters | Control plane invokes `CLUSTER SLOTDIFF` on the downstream shard primary. The downstream opens a separate connection to the upstream, authenticates as `ccr-repl-user`, runs `CLUSTER SHARDS`, compares the returned shard count and slot-to-shard map with its local view, and returns any differences.
| Discover the upstream | The downstream authenticates as `ccr-repl-user` on a reachable upstream member and runs the `CLUSTER MYSHARD`. 
| Start or resume the stream | The downstream authenticates to the upstream shard primary as `ccr-repl-user`, then uses the replication handshake, including `REPLCONF` and `PSYNC`.  On reconnect it verifies the peer shard ID before resuming from a saved replication history and offset. |

A separate user with different ACL can be used to execute commands such as `CLUSTER SHARDWRITEMODE` and `CLUSTER SHARDREPLICATE` on the downstream cluster.
To execute commands on the upstream nodes downstream node **explicitly supplies** the replication user’s credentials via its `AUTH` option. 

## Proposed commands

### `CLUSTER SHARDWRITEMODE`

```text
CLUSTER SHARDWRITEMODE READONLY
CLUSTER SHARDWRITEMODE READWRITE
```

Run either form on the downstream shard’s primary.
`READONLY` rejects client writes to that shard primary while replication continues.
`READWRITE` permits client writes again.
Both modes preserve the CCR attachment.

The shard primary replicates the write mode and its version to its local replicas through the shard’s replication stream.
This propagation stays within the shard and uses no cluster gossip.
The paired shard in the other cluster manages its own write mode.
Operators check the local shard’s applied mode and version through `CLUSTER INFO` which will expose a new field `shard_write_mode`.
This is used during CCR attachment and during coordinated switchover to fence writes.

**Persistence.**
Each member stores its shard ID, write mode and applied mode version together in its local `cluster-config-file` (typically `nodes.conf`).
The primary persists each mode change.
Each replica persists the version it applies from replication, including during a full sync.
On restart, the node restores the saved mode and version for its shard before serving clients.
Promotion preserves the replica’s applied mode and version.

For example, the proposed `nodes.conf` record below contains the record type, shard ID, applied mode and version, in that order.
The primary and any replica that has applied version 17 would each have this line in its own file.

```text
node-id-1 10.0.0.10:6379@16379,,shard-id=3ab47c10d8259e61177bf63c908de45a52f01bce myself,master - 0 0 8 connected 0-5460
node-id-2 10.0.0.11:6379@16379,,shard-id=3ab47c10d8259e61177bf63c908de45a52f01bce slave node-id-1 0 0 8 connected
vars currentEpoch 12 lastVoteEpoch 8
shard-write-mode 3ab47c10d8259e61177bf63c908de45a52f01bce readonly 17
```

### `CLUSTER SLOTDIFF`

**One invocation compares the entire upstream and downstream slot maps.**
Run `CLUSTER SLOTDIFF` on any downstream node and supply the address of any reachable upstream node.
The upstream node supplies its view cluster slot mapping.
Downstream node will then make requests to several additional upstream nodes it discovered from the first request to check the slot mapping. 
The reply reports shard counts and groups mismatched ranges by downstream shard.
If their views disagree, wait for convergence and retry the comparison.
Attachment rechecks alignment because ownership can change after this read-only preflight. 
When slots to shard mappings do not match, `CLUSTER SLOTDIFF` pairs upstream and downstream shards one-to-one to minimize the total number of slots that must move, then reports each slot range to move and its source and destination downstream shard IDs.

| Status | When to return it |
|---|---|
| `SHARD_COUNT_MISMATCH` | The counts differ. Report both counts and skip pairing. |
| `SLOT_MISMATCH` | The counts match, but even the best pairing requires at least one downstream slot to move. Return the move plan. |
| `MATCH` | The counts match and a one-to-one pairing requires zero slot moves. |


**Example with three shards per cluster.**
The control plane runs one command on a downstream node. 

```text
# executed on the downstream node
CLUSTER SLOTDIFF 2001:db8::10 6379 

# executed by the downstream node on the upstream node
AUTH ccr-repl-user <replication-password>
CLUSTER SHARDS

# once downstream discovers more upstream nodes it will run CLUSTER SHARDS on several upstream nodes 
```

#### Slots and shards match:

```
1# "status" => "MATCH"
2# "shard_counts" =>
   1# "upstream" => (integer) 3
   2# "downstream" => (integer) 3
3# "shard_pairs" =>
   1) 1# "upstream_shard_id" => "d654..."
      2# "downstream_shard_id" => "977f..."
   2) 1# "upstream_shard_id" => "4f82..."
      2# "downstream_shard_id" => "18fa..."
   3) 1# "upstream_shard_id" => "3b94..."
      2# "downstream_shard_id" => "b81d..."
4# "mismatched_slot_count" => (integer) 0
5# "slot_migrations" => (empty array)
```

#### Shard number mismatch:

```
1# "status" => "SHARD_COUNT_MISMATCH"
2# "shard_counts" =>
   1# "upstream" => (integer) 3
   2# "downstream" => (integer) 2
```

#### Shards match but slots mismatch.

This will give the minimum number of slot ranges migrations that need to happen to align shards and slots.  

```
1# "status" => "SLOT_MISMATCH"
2# "shard_counts" =>
   1# "upstream" => (integer) 3
   2# "downstream" => (integer) 3
3# "shard_pairs" =>
   1) 1# "upstream_shard_id" => "d654..."
      2# "downstream_shard_id" => "977f..."
   2) 1# "upstream_shard_id" => "4f82..."
      2# "downstream_shard_id" => "18fa..."
   3) 1# "upstream_shard_id" => "3b94..."
      2# "downstream_shard_id" => "b81d..."
4# "mismatched_slot_count" => (integer) 5
5# "slot_migrations" =>
   1) 1# "start_slot" => (integer) 5461
      2# "end_slot" => (integer) 5463
      3# "source_downstream_shard_id" => "977f..."
      4# "target_downstream_shard_id" => "18fa..."
      5# "upstream_shard_id" => "4f82..."
   2) 1# "start_slot" => (integer) 6000
      2# "end_slot" => (integer) 6001
      3# "source_downstream_shard_id" => "b81d..."
      4# "target_downstream_shard_id" => "18fa..."
      5# "upstream_shard_id" => "4f82..."
```

#### Align slot ownership before enabling CCR

Downstream A owns 539 slots that belong on downstream B to match upstream B.
Shard C already matches.
The control plane migrates the affected range entirely within the downstream cluster.

![Three-shard slot maps before and after alignment. The control plane moves slots 5461–5999 from downstream shard A to downstream shard B to match upstream ownership.](downstream-slot-ranges-before-and-after-alignment.png)

1. Connect to the returned source primary, downstream A at `[2001:db8:1::10]:6379`.
   Verify that its node ID and the target’s primary role still match the plan.
   If either primary or the slot map has changed, refresh the diff.
2. On downstream A, run the following command with the inclusive range and **downstream B’s primary node ID**:

   ```text
   CLUSTER MIGRATESLOTS SLOTSRANGE 5461 5999 NODE bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
   ```

3. Control Plane will poll `CLUSTER GETSLOTMIGRATIONS` on downstream cluster until the migrations complete.
   After the new ownership propagates, rerun `CLUSTER SLOTDIFF` and check that clusters now match.
   If there are any diffs repeat the migrations process.  

The control plane can now set each downstream shard to read-only and attach all three shard pairs.
[Atomic slot migration](https://valkey.io/topics/atomic-slot-migration/).

### `CLUSTER MYSHARD`

Query any reachable member of the paired upstream shard.
The proposed reply includes that shard’s ID, slot ranges and members, with each node’s role, endpoint, IP and service port.
The downstream needs one reachable address to start and can cache the returned members for rediscovery.
[MYSHARD proposal](https://github.com/valkey-io/valkey/pull/4835)

The following shows shard A’s slot range in this example (0–5460), its primary and local replica, and the shard ID returned at the end.

```text
127.0.0.1:30001> cluster myshard
1# "slots" =>
   1) (integer) 0
   2) (integer) 5460
2# "nodes" =>
   1) 1# "id" => "c65db6b2bc891c0672bc4fb26755958b0196731c"
      2# "port" => (integer) 30001
      3# "ip" => "127.0.0.1"
      4# "endpoint" => "127.0.0.1"
      5# "role" => "master"
      6# "replication-offset" => (integer) 69496
      7# "health" => "online"
   2) 1# "id" => "a9676836a2bd0c2ff720a31030bb11d97be7c79c"
      2# "port" => (integer) 30004
      3# "ip" => "127.0.0.1"
      4# "endpoint" => "127.0.0.1"
      5# "role" => "replica"
      6# "replication-offset" => (integer) 69496
      7# "health" => "online"
3# "id" => "784682ca3a25f2d0068755f3f41a982cbe316226"
```

#### Discovering the upstream shard over IPv4 or IPv6

Cross-cluster replication supports IPv4-only, IPv6-only, and dual-stack deployments.
When clusters are in different networks, the control plane supplies an upstream address and service port that the downstream can reach.
For example, an installation can use IPv4 within each region and IPv6 between regions, or use IPv4 throughout.

The downstream connects over that address, authenticates, and issues `CLUSTER MYSHARD` to discover the other members of its paired upstream shard.
It repeats this query periodically against a known upstream shard member and refreshes its local view only after verifying that the returned shard ID matches the expected upstream shard ID.

During provisioning, configure **each node in each cluster** to advertise its own address.
For example, these settings describe a single dual-stack node:

```text
CONFIG SET cluster-announce-client-ipv4 192.0.2.10
CONFIG SET cluster-announce-client-ipv6 2001:db8::10
```

With those settings, the connection carrying the topology query determines which numeric address appears in that node’s `ip` field.
The `endpoint` field follows the configured endpoint preference:

| Connection to upstream | `ip` in the reply | `endpoint` when IP is preferred | `endpoint` when hostname is preferred |
| --- | --- | --- | --- |
| IPv4 | `192.0.2.10` | `192.0.2.10` | `a1.upstream.example` |
| IPv6 | `2001:db8::10` | `2001:db8::10` | `a1.upstream.example` |

The hostname example assumes `cluster-announce-hostname a1.upstream.example` and `cluster-preferred-endpoint-type hostname`.
A caller using the hostname needs DNS to resolve it to a reachable address in the chosen network.
If a member has no announcement for the connection’s network (IPv4 or IPv6), its `ip` field falls back to its ordinary cluster IP.
[Topology reply fields](https://valkey.io/commands/cluster-shards/)

Transient disconnect.
If the replication connection drops, the downstream shard primary first attempts to reconnect to the same upstream node.
On a sustained disconnect, the downstream queries a cached member for the current primary, verifies the expected upstream shard ID and reconnects.
A cached replica can answer the discovery query even though V1 streams only from the primary. 

### `CLUSTER SHARDREPLICATE`

```text
CLUSTER SHARDREPLICATE 2001:db8::10 6379
CLUSTER SHARDREPLICATE NO ONE
```

On every attach, the downstream shard primary checks that its own write mode is `READONLY`.
If the mode is `READWRITE`, it rejects the request before starting replication or replacing data.
The control plane sets the mode explicitly with `CLUSTER SHARDWRITEMODE READONLY` on each downstream shard primary and confirms its mode before attaching that shard to its upstream partner. 
Each attachment automatically rechecks slot ownership against the upstream partner, even after a successful `CLUSTER SLOTDIFF` preflight.
A mismatch fails the attachment before data transfer and the control plane will need to align the slots to shards.
On a match, Valkey records the peer shard identity and starts replication.

**A fresh attachment replaces the downstream shard’s entire dataset.**
When the initial full sync installs the upstream snapshot, all downstream keys are removed and upstream keys are written.
The shard remains a primary in its local cluster and feeds the resulting data to its local replicas.
An `OK` reply means the sync request was accepted.
Check replication progress before declaring the shard ready.

#### Detaching and changing the configured upstream

While an attachment is configured, a `CLUSTER SHARDREPLICATE <ip> <port>` request naming a different endpoint must return an error and preserve the existing attachment and data.
This also applies while the link is disconnected.
Automatic rediscovery after an upstream election continues the existing attachment to the same verified shard.

To deliberately switch a downstream shard from `2001:db8::10` to `2001:db8::20`, run these commands in order on its local primary:

```text
CLUSTER SHARDREPLICATE NO ONE
CLUSTER SHARDREPLICATE 2001:db8::20 6379
```

1. **Detach.**
   `NO ONE` stops the incoming stream and reconnect attempts while preserving the current data and write mode.
   If the shard is already detached, repeating the command is idempotent and returns `OK`.
   Notify the upstream to remove this specific registration.
   If upstream is unreachable, the detachment should still succeed.
2. **Reattach.**
   Keep the downstream read-only.
   The second command validates the new upstream and creates a fresh attachment.
   Its initial full sync replaces the data retained at detach.
   To recreate CCR for an entire cluster, repeat this sequence for each affected downstream shard and its matching upstream partner.
   [Shard attachment prototype](https://github.com/dmitrypol/valkey/pull/9)

### `CLUSTER CCRINFO`

```text
CLUSTER CCRINFO
```

The proposed reply is a **cluster-wide view assembled from local shards**.
Each local shard primary reports its own attachments and observations.
IDs are abbreviated.

#### Upstream view of multiple downstream clusters

For each downstream attachment, upstream shard A records the paired downstream shard ID and the **one downstream node receiving its stream**.
That node is the downstream shard primary, which feeds its own local replicas.
The upstream can report the receiver’s node ID, endpoint, link state and last acknowledged offset without discovering the downstream shard’s other members.

```
1# "shards" =>
   1) 1# "local_shard_id" => "ab70…"
      2# "slots" =>
         1) 1) (integer) 0
            2) (integer) 8191
      3# "downstream" =>
         1) 1# "shard_id" => "d41a…"
            2# "node_id" => "d101…"
            3# "ip" => "2001:db8:1::10"
            4# "port" => (integer) 6379
            5# "state" => "online"
            6# "offset" => (integer) 9100
         2) 1# "shard_id" => "e72c…"
            2# "node_id" => "e201…"
            3# "ip" => "2001:db8:2::10"
            4# "port" => (integer) 6379
            5# "state" => "disconnected"
            6# "offset" => (integer) 8750
   2) 1# "local_shard_id" => "bc81…"
      2# "slots" =>
         1) 1) (integer) 8192
            2) (integer) 16383
      3# "downstream" =>
         1) 1# "shard_id" => "d52b…"
            2# "node_id" => "d102…"
            3# "ip" => "2001:db8:1::20"
            4# "port" => (integer) 6379
            5# "state" => "online"
            6# "offset" => (integer) 12400
         2) 1# "shard_id" => "e83d…"
            2# "node_id" => "e202…"
            3# "ip" => "2001:db8:2::20"
            4# "port" => (integer) 6379
            5# "state" => "online"
            6# "offset" => (integer) 12350
```

Each attachment has its own progress.
For the disconnected link, the downstream identity, endpoint and offset are the last observed values.
After a downstream election, the new primary opens an authenticated connection to the upstream.
The upstream updates the attachment’s `node_id` and endpoint from that handshake.
Its paired downstream `shard_id` stays the same.
Detaching one downstream leaves the other attachment intact.

#### Downstream view of its upstream shard

```
1# "shards" =>
   1) 1# "local_shard_id" => "d41a…"
      2# "slots" =>
         1) 1) (integer) 0
            2) (integer) 8191
      3# "upstream" =>
         1# "shard_id" => "ab70…"
         2# "state" => "online"
         3# "replicating_from_node_id" => "a010…"
         4# "replid" => "6f03…"
         5# "applied_offset" => (integer) 9100
         6# "observed_source_offset" => (integer) 9200
         7# "known_hosts" =>
            1) 1# "node_id" => "a010…"
               2# "role" => "primary"
               3# "ip" => "2001:db8::10"
               4# "port" => (integer) 6379
            2) 1# "node_id" => "a011…"
               2# "role" => "replica"
               3# "ip" => "2001:db8::11"
               4# "port" => (integer) 6379
   2) 1# "local_shard_id" => "d52b…"
      2# "slots" =>
         1) 1) (integer) 8192
            2) (integer) 16383
      3# "upstream" =>
         1# "shard_id" => "bc81…"
         2# "state" => "online"
         3# "replicating_from_node_id" => "b020…"
         4# "replid" => "8a14…"
         5# "applied_offset" => (integer) 12400
         6# "observed_source_offset" => (integer) 12450
         7# "known_hosts" =>
            1) 1# "node_id" => "b020…"
               2# "role" => "primary"
               3# "ip" => "2001:db8::20"
               4# "port" => (integer) 6379
            2) 1# "node_id" => "b021…"
               2# "role" => "replica"
               3# "ip" => "2001:db8::21"
               4# "port" => (integer) 6379
```

The downstream shard primary runs `CLUSTER MYSHARD` on a reachable member of the paired upstream shard at attach time and periodically while attached.
It authenticates the discovery connection as the `ccr-repl-user`, verifies the upstream shard ID, and refreshes the cached node IDs, endpoints and roles.
On a sustained disconnect, it can query a cached member to find the newly elected primary.
It uses the same mechanism over IPv4 or IPv6 and requires no cross-cluster gossip.
If a refresh fails, retain the last known membership and mark it stale in the cluster-wide view.
After rediscovery, the downstream requests partial resynchronization using its saved replication ID and applied offset.
Each shard falls back to full sync independently if the upstream cannot supply the missing history.
After a downstream election, the newly elected local primary restores its attachment and reconnects. 

## Failover




## Moving slot 1 while replication is active

**There is no cross-cluster gossip.**
Upstream B announces ownership only on the upstream cluster bus.
Downstream B announces ownership only on the downstream cluster bus, after the downstream handoff.
The two clusters have separate slot maps and may temporarily report different owners while replication catches up.

Start one atomic slot migration from upstream A to upstream B.
Valkey copies the slot, streams concurrent changes and briefly pauses writes on upstream A for the final handoff.
Upstream B claims the slot and announces ownership on its local cluster bus.
The WAN can still be behind.
Downstream A continues to serve reads until the downstream handoff is safe.

**Reusing atomic slot migration.**
Start the move on upstream A with `CLUSTER MIGRATESLOTS SLOTSRANGE 1 1 NODE <upstream-B-node-id>`.
Reuse its migration name, its snapshot of the slot and its ordered stream of changes.
As upstream B imports the keys it already propagates them to its local replicas.
CCR would also carry the import to downstream B.
This gives the downstream a staged copy without starting a second atomic slot migration between downstream A and B.

The proposed extension sends the imported keys and updates on upstream B’s ordinary cross-cluster stream.
Downstream B stages that copy, hidden from reads.
Only the upstream initiates the migration.
[Valkey atomic slot migration](https://valkey.io/topics/atomic-slot-migration/)

![How the upstream and downstream shards coordinate a slot ownership handoff](slot-ownership-handoff-during-replication.png)

### When downstream B may serve the slot

Each marker names the same atomic migration, upstream source and target shard IDs, and slot range.
`SOURCE-END` follows A’s final write for the range and precedes cleanup.
`TARGET-COMMIT` follows B’s imported data and its upstream ownership decision.
Processing a marker proves progress on that shard’s stream only.

After B applies `TARGET-COMMIT`, downstream B reports readiness to downstream A.
After A also applies `SOURCE-END`, downstream A records the grant and fences old-owner reads.
B records the claim, exposes the staged data and announces ownership locally.
A releases its old copy after observing B’s claim.
A delayed cleanup from upstream must preserve A’s serving copy until that handoff.

Both markers and the downstream grant are proposed protocol additions.
Persist progress by attachment and migration ID so a retry can repeat a grant or claim safely.
If a full sync skips a marker, reconcile ownership and staged data before serving the slot or permitting promotion.

### Example messages for one slot move

The following is a decoded command trace for slot 1 moving from upstream A to upstream B.
`CCR-MARK` and the downstream handoff messages are **proposed internal protocol additions**.
The names and argument layout are open for review.
`m`, `a` and `b` below stand for the same full identifiers on both streams:

| Alias | Field | Example value |
| --- | --- | --- |
| `m` | Existing atomic slot migration name | `7d37a1c6362e8a7b7e0f0ff9bc749a01835b34bd` |
| `a` | Upstream source shard ID | `3648ae52984c67cebdf151e43f268eeba29f8cc2` |
| `b` | Upstream target shard ID | `d169aed6e3974c9a50379c4cb12139a4a4396c24` |

**Upstream A → downstream A.**
The serving copy of `{22179}:counter` starts at 10.
Downstream A applies the last increment, then records that upstream A has finished writing this range.
It retains its serving copy until the local handoff.

```text
INCR {22179}:counter
CCR-MARK SOURCE-END m FROM-SHARD a TO-SHARD b SLOTSRANGE 1 1
```

**Upstream B → downstream B.**
The imported snapshot contains 10.
Downstream B stages the snapshot and the subsequent increment in stream order.
When it applies `TARGET-COMMIT`, its staged copy contains 11 and upstream B has claimed the slot.

```text
CCR-MARK IMPORT-BEGIN m FROM-SHARD a TO-SHARD b SLOTSRANGE 1 1
SET {22179}:counter 10
INCR {22179}:counter
CCR-MARK TARGET-COMMIT m FROM-SHARD a TO-SHARD b SLOTSRANGE 1 1
```

**Inside the downstream cluster.**
B tells A it has applied `TARGET-COMMIT(m)`.
Once A has also applied `SOURCE-END(m)`, A records the grant, fences its old serving copy and grants the range to B.
B records its claim, serves the staged value **11**, and announces ownership on its local cluster bus.
Each copy applied the increment once.
A can clean up after B’s claim is confirmed.

The streams can arrive in either order.
If B’s link stalls after `IMPORT-BEGIN`, A can receive `SOURCE-END` and still serve the old range.
B’s import stays hidden until both sides can complete the local handoff.
Across regions, the marker rides on the same ordered replication stream as the data it describes.

## Emergency detach and coordinated switchover

### Emergency detach

When the upstream is unreachable, the operator can promote the downstream using the data each shard has already applied.
A write operation acknowledged upstream may be missing downstream.
For a whole-cluster promotion, run the following steps across all shard pairs.

1. **Detach while read-only.**
   Run `CLUSTER SHARDREPLICATE NO ONE` on each downstream shard primary.
   This stops the incoming stream and reconnect attempts, preserves the local data, and leaves the shard read-only.
   This can complete locally during the upstream connection loss.
   If interrupted, repeat the command on any shard.
   The command is idempotent.
2. **Verify before enabling writes.**
   Confirm in `CLUSTER CCRINFO` that every intended shard is detached.
   If a slot handoff was in progress, resolve local ownership before opening the affected slots to writes.
   Confirm that the former upstream cannot accept client writes, including from clients still connected there.
   A lost replication link alone cannot establish that fence.
3. **Enable client writes.**
   Run `CLUSTER SHARDWRITEMODE READWRITE` on each promoted shard primary.
   Verify the applied mode with `CLUSTER INFO` on each current primary, then direct client traffic to the promoted cluster.

### Coordinated switchover

Write authority and replication direction change at different times.
The operator or control plane first makes the **upstream read-only while replication keeps running**.
This gives the downstream time to apply the final accepted writes.
During the transition, both clusters can be read-only.

| Step | Operator action | Condition before continuing |
| --- | --- | --- |
| 1. Fence the upstream | Run `CLUSTER SHARDWRITEMODE READONLY` on every current upstream shard primary. Leave every shard attached. | Confirm the requested mode and version with `CLUSTER INFO` on every upstream primary. The fence must cover in-flight writes and any node that can become a writer during the operation. |
| 2. Wait for each shard | After fencing, record each upstream shard’s replication ID and offset. Wait for the paired downstream to apply through that position on compatible history. | Every pair must reach its own checkpoint and finish any pending slot handoff. If a primary changes or a shard becomes unreachable, revalidate its fence and checkpoint before proceeding. |
| 3. Detach the downstream | Issue `CLUSTER SHARDREPLICATE NO ONE` on every downstream shard primary. | Confirm every incoming attachment has stopped. Both clusters still reject client writes. |
| 4. Enable the new writer | Issue `CLUSTER SHARDWRITEMODE READWRITE` on every former downstream shard primary. | Confirm the mode on its shard primaries before directing client writes there. Keep the former upstream read-only. |
| 5. Reverse replication | On each former upstream shard primary, issue `CLUSTER SHARDREPLICATE <new-upstream-ip> <port>` for its partner. | Verify that every reversed link is healthy and caught up before declaring cross-cluster protection restored. |

If a planned switchover stops after only some shards detach, keep both clusters read-only and resume from the last confirmed step.
A WAN disconnect alone never promotes a cluster.

## Operating

### Restricting automatic replica migration

Replica migration reassigns a local replica to a different shard whose primary needs a replica.
Slot migration moves hash-slot ownership between shards.
The CCR restriction here applies to the **replica being considered for reassignment**.
[Valkey cluster specification](https://valkey.io/topics/cluster-spec/)

V1 streams from upstream shard primaries, so enabling CCR alone leaves automatic replica migration available under its existing policy.
If Valkey later supports replica senders, apply this rule when choosing a migration candidate:

| Local setting and attachment state | May this replica migrate automatically? |
| --- | --- |
| `cluster-allow-replica-migration no` | No. Honor the configured policy. |
| Migration enabled, at least one downstream shard designates this replica as its source | No. Keep it in its upstream shard, including through a temporary WAN disconnect or restart. |
| Migration enabled, no downstream attachment designates this replica | Yes, if it meets the usual Valkey eligibility and migration-barrier checks. |

Track the restriction from configured attachments.
When multiple downstreams use the same replica, release it only after the last one detaches or confirms another sender.
Recheck eligibility at reassignment so a concurrent attach cannot select a replica that is leaving.
A replica that stays in its shard remains eligible for local failover under the normal election rules.

### Live slot migration

V1 supports upstream-initiated atomic slot migration while CCR stays attached.
Each downstream applies the replicated data and completes its own ownership handoff as described in [Moving slot 1 while replication is active](#moving-slot-1-while-replication-is-active).
Valkey rejects independently initiated ownership changes on an attached downstream.
A managed service can still restrict upstream slot moves through its control plane.

V1 includes recovery from an interrupted handoff.
If a replication link drops or a shard restarts, the downstream must establish which writes were applied and which shard owns the range before exposing the imported copy.
Replaying the handoff must preserve each write exactly once.

### Questions

1.  Can each cluster keep its native shard IDs and persist the pair?
    What must survive a local election or a full resync?

2.  Does `CCRINFO` merit its own cluster-wide reply?
    Which observations belong in `INFO REPLICATION` or on the shard primary?

3.  Is primary-only sourcing sufficient for V1?
    When would replica fan-out justify source selection and a replica migration guard?

4.  If downstream B loses its link after upstream commits, what durable evidence lets it claim the slot after restart without losing or replaying an `INCR`?
