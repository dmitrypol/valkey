# CLUSTER SHARDREPLICATE

## Table of contents

- [Command behavior](#command-behavior)
  - [Idempotency](#idempotency)
  - [Validation before attach](#validation-before-attach)
    - [Downstream validation](#downstream-validation)
    - [Upstream validation](#upstream-validation)
  - [Typical attach flow](#typical-attach-flow)
    - [Timeouts and remote errors](#timeouts-and-remote-errors)
    - [Authentication](#authentication)
  - [Typical detach flow](#typical-detach-flow)
- [Replication](#replication)
- [Connection management](#connection-management)
  - [Periodic refresh of upstream shard topology](#periodic-refresh-of-upstream-shard-topology)
  - [Temporary disconnect](#temporary-disconnect)
  - [Prolonged disconnect](#prolonged-disconnect)
  - [Upstream failover](#upstream-failover)
  - [Downstream failover](#downstream-failover)
  - [Resuming the replication stream](#resuming-the-replication-stream)
- [Control plane workflow](#control-plane-workflow)
  - [Initial setup](#initial-setup)
  - [Planned switchover](#planned-switchover)
  - [Single-node shard recovery](#single-node-shard-recovery)
    - [Upstream](#upstream)
    - [Downstream](#downstream)
- [Implementation and testing](#implementation-and-testing)
  - [Unit tests](#unit-tests)
  - [Integration tests](#integration-tests)
- [V-next features](#v-next-features)

## Command behavior

`CLUSTER SHARDREPLICATE` starts cross-cluster replication for one shard.
The control plane sends the command to the downstream shard primary, which replicates from the matching upstream shard primary.       

```text
CLUSTER SHARDREPLICATE <upstream-ip> <upstream-port>
CLUSTER SHARDREPLICATE NO ONE
```

The supplied IP address and port must identify the primary of the upstream shard to which the downstream shard will attach.

For a new attachment, `CLUSTER SHARDREPLICATE` [validates both shards](#validation-before-attach) before changing the replication configuration.
Once validation succeeds, the downstream primary configures the attachment, starts the first connection attempt, and returns `OK` to the control plane.
The command does not wait for the replication handshake or synchronization to complete.

The control plane uses the attach form of `CLUSTER SHARDREPLICATE` to establish or recreate a replication attachment, including during [single-node shard recovery](#single-node-shard-recovery).
During normal upstream or downstream failover, Valkey resumes replication using the existing attachment without running `CLUSTER SHARDREPLICATE` again.

Within a downstream cluster, only one downstream shard can attach to a given upstream shard.
This rule also applies to concurrent requests and shards that own zero slots.

### Idempotency

Both forms of `CLUSTER SHARDREPLICATE` are idempotent, so the control plane can retry after a lost reply.

- If the **configured endpoint** is still the verified primary of the same upstream shard, the downstream primary returns `OK` without restarting synchronization or resetting the upstream replication data.
- If the **endpoint is unreachable**, the downstream primary returns a retryable error and preserves the existing attachment and upstream replication data.
- Repeating `CLUSTER SHARDREPLICATE NO ONE` on an **already detached shard** returns `OK` and preserves the upstream replication data.

### Validation before attach

Before issuing the command, the control plane runs `CLUSTER SHARDCOMPARE` and aligns shard counts and slot assignments as needed.
It sets `cluster-ccr-role` to `downstream` on every primary and replica in the downstream cluster and verifies it with `CONFIG GET cluster-ccr-role`.

`CLUSTER SHARDREPLICATE` performs its own checks in the following order.
At the first failure, it returns an error and preserves the shard's existing replication configuration.

#### Downstream validation

1. The receiving node verifies locally that it is a shard primary with `cluster-ccr-role downstream`.
2. It runs `CLUSTER INFO CCR` on every replica in its shard and requires each to report `role:downstream`.

The command contacts the upstream endpoint only after it verifies the downstream role on every member of the receiving shard.

#### Upstream validation

The control plane supplies only the upstream IP address and port.
As part of executing `CLUSTER SHARDREPLICATE` the downstream primary connects to that address and runs the following checks:

1. It runs `CLUSTER INFO CCR` on the supplied endpoint and requires `role:upstream` and a valid `local_shard_id`.
2. It runs `ROLE` on the same connection and requires the first reply element to be `master`, confirming that the connected node is a primary.
3. It runs `CLUSTER SHARDCOMPARE` again because slot ownership may have changed since the control plane's comparison.
   `CLUSTER SHARDCOMPARE` sends `CLUSTER SHARDS` once over the same upstream connection to fetch the current shard IDs and slot ranges.
   It compares that map with the downstream topology and returns a status and, when shard counts match, `shard_pairs`.
4. `CLUSTER SHARDREPLICATE` requires `MATCH` and looks up the receiving shard in `shard_pairs`.
   The paired `remote_shard_id` must equal the endpoint's `local_shard_id` from `CLUSTER INFO CCR`, even when both shards own zero slots.

### Typical attach flow

After `CLUSTER SHARDCOMPARE` returns `MATCH`, the control plane passes the `ip` and `port` from each pair’s `remote_primary_endpoint` to `CLUSTER SHARDREPLICATE` on the corresponding downstream primary.
In this example, `valkey-cli` connects to the downstream shard primary at `192.0.2.10:6379` and passes `[2001:db8::20]:6379` as the upstream endpoint.

```sh
valkey-cli -h 192.0.2.10 -p 6379 CLUSTER SHARDREPLICATE 2001:db8::20 6379
```

At the first failed check, the downstream primary returns the error to the control plane and skips all remaining steps.

```mermaid
---
config:
  theme: base
  themeVariables:
    actorBkg: "#ECECFF"
    actorBorder: "#9370DB"
    actorTextColor: "#000000"
    actorLineColor: "#9370DB"
    noteBkgColor: "#FFF2A8"
    noteBorderColor: "#B58B00"
    noteTextColor: "#332600"
  sequence:
    mirrorActors: false
---
sequenceDiagram
    participant CP as Control plane
    participant D as Downstream primary
    participant R as Downstream replicas
    participant U as Upstream primary

    CP->>D: CLUSTER SHARDREPLICATE
    D->>D: Check local primary status and CCR role
    Note over CP,D: Return error unless this is a downstream primary
    D->>R: CLUSTER INFO CCR on each replica
    R-->>D: role:downstream
    Note over CP,D: Return error if any replica's role is wrong or unknown

    D->>U: Connect and AUTH if configured
    Note over CP,D: Return error on connection or authentication failure
    D->>U: CLUSTER INFO CCR
    U-->>D: role:upstream and local_shard_id
    Note over CP,D: Return error on invalid CCR role or shard ID
    D->>U: ROLE on the same connection
    U-->>D: master
    Note over CP,D: Return error unless ROLE confirms a primary

    D->>D: Start CLUSTER SHARDCOMPARE
    D->>U: CLUSTER SHARDS as part of the comparison
    U-->>D: Shards, nodes and slot ranges
    Note over CP,D: Return error if the shard map is unavailable or invalid
    D->>D: Compare shard counts and slot assignments
    Note over CP,D: Return error unless the result is MATCH
    D->>D: Match local_shard_id to the paired upstream shard and check uniqueness
    Note over CP,D: Return error on wrong shard or conflicting attachment

    D->>D: Configure the upstream attachment
    D->>U: Start the first replication connection attempt
    D-->>CP: OK
    D->>U: Replication handshake (asynchronous)
    U-->>D: Accept full sync
    U->>D: Transfer snapshot, then stream updates
```

#### Timeouts and remote errors

Validation uses non-blocking I/O, so only the control plane's connection waits for remote replies while Valkey continues serving other clients.
The downstream primary has `repl-timeout` seconds (60 by default) from receipt of the command to complete validation and initiate the replication connection.
If validation fails or the deadline expires, the command reports the failed step and preserves the existing replication configuration.

The connection attempt starts a fresh `repl-timeout` timer for connection setup and the handshake.
During initial sync and streaming, `repl-timeout` limits how long the link can go without progress.

| Failed check | Example error reply |
| --- | --- |
| Validation deadline | `ERR Timed out waiting for CLUSTER SHARDS from the upstream primary` |
| Upstream connection | `ERR Connection refused by [2001:db8::20]:6379` |
| Upstream authentication | `ERR Upstream authentication failed` |
| Upstream command permission | `ERR Upstream denied permission to run CLUSTER SHARDS` |
| Downstream peer unreachable | `ERR Cannot verify CCR role of downstream replica 192.0.2.11:6379` |
| Missing CCR role | `ERR Upstream CLUSTER INFO CCR reply is missing the role field` |
| Missing upstream shard ID | `ERR Upstream CLUSTER INFO CCR reply is missing local_shard_id` |
| Wrong upstream CCR role | `ERR Expected upstream CCR role at [2001:db8::20]:6379, got downstream` |
| Wrong downstream CCR role | `ERR Expected downstream CCR role at 192.0.2.11:6379, got upstream` |
| Command sent to a replica | `ERR Run CLUSTER SHARDREPLICATE on the downstream shard primary` |
| Upstream endpoint is a replica | `ERR Upstream endpoint [2001:db8::20]:6379 is a replica` |
| Invalid topology | `ERR Incomplete upstream slot map: slot 8192 has no owner` |
| Shard count mismatch | `ERR SHARD_COUNT_MISMATCH: 3 downstream shards, 4 upstream shards` |
| Slot mismatch | `ERR SLOT_MISMATCH: 12 slots need to move before attachment` |
| Wrong shard pair despite a topology match | `ERR Upstream primary belongs to a different shard than the one paired with this downstream shard` |
| Conflicting attachment | `ERR Another shard in this downstream cluster already replicates from the requested upstream shard` |

#### Authentication

`CLUSTER SHARDREPLICATE` uses the downstream primary's configured `primaryuser` and `primaryauth` to authenticate to the upstream primary for pre-attach validation.
The downstream primary uses the same account for the replication handshake, and the established replication connection uses that account to stream updates.
If the connection drops, the downstream primary uses the configured credentials to authenticate again when it reconnects.

| Where the configured account is used | Required command permissions |
| --- | --- |
| Upstream endpoint, role and shard checks | `CLUSTER INFO CCR` to read the CCR role and shard ID, and `ROLE` to confirm the connected node is a primary. |
| Upstream primary, as part of `SHARDCOMPARE` check | `CLUSTER SHARDS` to fetch the topology for the local comparison and shard pairing. |
| Upstream primary, shard discovery | `CLUSTER MYSHARD` new command to fetch the topology of the upstream primary's shard once that command is available. |
| Upstream primary, during replication | `PING`, `REPLCONF`, and `PSYNC` for the single-channel handshake, plus `SYNC` for the proposed [dual-channel full sync](#v-next-features). |
| Other members of the receiving downstream shard | `CLUSTER INFO CCR` to verify each member's node-local CCR role using the configured credentials. |
| Downstream cluster, standalone topology comparison | `CLUSTER SHARDCOMPARE` new command to let the same account invoke a standalone comparison. |

During disaster recovery upstream and downstream may switch roles.
Provision the same replication user with the same ACL on every node in the upstream and downstream clusters.

Grant the following ACL to dedicated `primaryuser` account.
The `CLUSTER` subcommands in this ACL are read-only and do not grant permission to change cluster.

```text
+ping +replconf +psync +sync +role +cluster|shards +cluster|info +cluster|myshard +cluster|shardcompare
```

`CLUSTER SHARDREPLICATE` reads the node-local `role` field from `CLUSTER INFO CCR` on each queried node.
The `+cluster|info` grant covers this form of `CLUSTER INFO`.
The receiving primary reads its own CCR role and topology locally and runs the `CLUSTER SHARDCOMPARE` logic as a required part of attachment.
The control plane's local account needs permission to invoke `CLUSTER SHARDREPLICATE` and, when it runs a standalone comparison, `CLUSTER SHARDCOMPARE`.
If authentication or a validation command fails before attachment, `CLUSTER SHARDREPLICATE` returns an error and leaves the existing replication configuration intact.

### Typical detach flow

The control plane sends `CLUSTER SHARDREPLICATE NO ONE` to the primary of each downstream shard it wants to detach.
The primary stops cross-cluster replication, topology refresh, and reconnect attempts, clears the attachment, and returns `OK` without contacting or authenticating to the upstream.
The shard retains its dataset, last valid upstream replication data, and read-only role.
Local replication continues.

## Replication

Cross-cluster replication reuses Valkey's existing replication handshake, snapshot transfer, and command stream.
The downstream node remains the **read-only primary** of its shard and acts as a replica on the upstream connection.
With `cluster-ccr-role downstream`, it rejects client writes but applies updates from the upstream primary and serves its local replicas.

Once the command starts the first connection attempt, Valkey's replication state machine handles connection setup, the handshake, and retries.
If the connection or handshake fails after `OK`, the attachment remains configured and `replicationCron` retries the connection.

When the connection opens, the downstream primary begins the standard replication handshake.
It sends `PING`, authenticates if configured, and exchanges replication settings and capabilities using `REPLCONF`.
It then sends `PSYNC` to request full or partial synchronization.

On the first attachment to an upstream shard, the downstream primary always requests a full synchronization with `PSYNC ? -1`.
The upstream primary replies with `+FULLRESYNC <replid> <offset>` and sends the snapshot.
**Installing the snapshot replaces the entire downstream shard dataset**, removing any keys that exist only downstream.
After the downstream primary installs the snapshot, its local replicas must resynchronize with it.
The command returns `OK` when the first connection attempt starts, before the snapshot is installed.

The downstream primary receives the snapshot and subsequent updates over a single connection.
After installing the snapshot, it sets its local replication offset to the upstream snapshot offset.
As in Valkey's chained replication, it forwards the exact bytes it applies to its local replicas in stream order.
Cross-cluster replication honors the downstream primary's `repl-diskless-load` setting.

**Replication IDs and offsets.**
The upstream and downstream shards maintain separate local replication IDs so either shard can promote a local replica independently.
The upstream primary shares its standard replication history with local replicas and downstream primaries without creating a separate history per link.
On the upstream primary, `CLUSTER INFO CCR` reports these fields.

| Field | Valkey internal field | Meaning |
| --- | --- | --- |
| `upstream_replid` | `server.replid` | ID of the current replication history. |
| `upstream_replid2` | `server.replid2` | Previous replication ID retained on promotion, if available. |
| `upstream_repl_offset` | `server.primary_repl_offset` | Current byte offset, which advances as the upstream primary emits replication data. |
| `upstream_second_repl_offset` | `server.second_replid_offset` | Fixed maximum `PSYNC` request offset for the previous ID, one byte beyond the last shared offset, subject to backlog availability. |

Nodes in a shard pair can lag behind one another, but nodes that have applied the same stream bytes have the same offset.
Each downstream node saves the paired upstream shard ID and upstream replication ID alongside its dataset and uses its own last applied byte offset.
If partial synchronization changes the upstream ID, the downstream primary disconnects its local replicas before forwarding new bytes.
Valkey already uses this disconnect-and-reconnect pattern in chained replication, and the proposed CCR handshake adds separate metadata.
During the local reconnect handshake, it sends the new upstream ID and the offset where the ID takes effect as separate metadata, leaving the local replication ID and stream bytes unchanged.
A lagging replica keeps the previous upstream ID until it reaches that boundary.
Replicas need not mirror all four upstream fields, including `upstream_replid2` and `upstream_second_repl_offset`.

On promotion, the replica changes its local replication ID but retains its upstream replication data.
If that data is valid, it requests [partial synchronization](#resuming-the-replication-stream) from the paired shard's verified upstream primary using `PSYNC` with the saved upstream replication ID and the last applied upstream offset plus one.
The upstream primary checks the ID against its current and previous IDs, enforces the cutoff for the previous ID, and checks that its backlog covers the gap.
An incompatible history or a gap beyond the backlog requires a full synchronization.

## Connection management

### Periodic refresh of upstream shard topology

At attach time, the downstream primary caches the paired upstream shard's members from the `CLUSTER SHARDS` reply used by `CLUSTER SHARDCOMPARE`.
It keeps the authenticated validation connection open as a control connection, separate from the replication stream.
Only the downstream primary periodically sends `CLUSTER MYSHARD` to the upstream primary over this connection.

The downstream primary uses the existing `replicationCron` to schedule one asynchronous refresh per second.
It skips the refresh if a request is still in progress or less than one second has elapsed since the last attempt started.
Non-blocking event handlers manage connection setup, authentication, and the request and reply.
The node discards a pending refresh result if its attachment changes or it loses its primary role before the reply arrives.
If the control connection times out, the downstream primary keeps the last verified topology and schedules a retry one second later without interrupting replication.

The downstream primary accepts a refresh only if it describes the paired upstream shard and identifies exactly one primary.
It stores the versioned snapshot in `server.cluster->ccr_peers` (`clusterMsgPingExtCcrShardPeers`), with one `clusterMsgCcrPeer` per upstream member.
Each record contains the shard ID, node ID, role, IP address, and port.
When the topology changes, the primary increments the snapshot version and shares it with its local replicas through the [CCR shard peers extension](https://github.com/dmitrypol/valkey/blob/294974d62ae2749eb280635b48bb07a389ffb036/design-docs/ccr-topology-gossip.md).
Each downstream shard member saves the updated topology in [`nodes.conf`](https://github.com/dmitrypol/valkey/blob/39045896738d5e9d97282753380c0dab7f3be165/design-docs/ccr-nodes-conf-persist.md) for recovery after restart.

[`CLUSTER INFO CCR`](https://github.com/dmitrypol/valkey/blob/ee82d78528eeae33a82ba014dc7788bd7416fe8e/design-docs/cluster-info-ccr.md#downstream-view) reports the cached `upstream_shard_id`, `upstream_node_count`, and `upstream_nodeN` entries without contacting the upstream.
Only the downstream primary reports `upstream_topology_age_seconds`, the number of whole seconds since it last verified the upstream topology.
It reports `-1` until its first successful verification after attachment, restart, or promotion.
A successful refresh resets the age to zero even if membership is unchanged, while a failed refresh leaves the timer running.
Downstream replicas report their cached topology but omit `upstream_topology_age_seconds` because they do not query the upstream shard directly.

### Temporary disconnect

Cross-cluster replication reuses Valkey's existing disconnect and reconnect code.
When the replication link drops, the downstream primary preserves its dataset, attachment, and upstream replication data.
Its local replicas stay connected.
It immediately tries to reconnect to the same upstream endpoint without waiting for the next `replicationCron` tick.
If the attempt fails, `replicationCron` retries the connection.

Before requesting `PSYNC`, the downstream primary verifies that the endpoint is still the primary of the paired upstream shard and has the upstream CCR role.
If verification succeeds, it requests [partial synchronization](#resuming-the-replication-stream) from the first byte after the last applied upstream offset.
If the former primary is now a replica, the downstream primary starts [upstream failover discovery](#upstream-failover).

### Prolonged disconnect

If the immediate reconnect fails, the downstream primary keeps retrying the original upstream primary through Valkey's existing `replicationCron` reconnect path.
In parallel, it sends `CLUSTER MYSHARD` to one cached replica at a time, rotating through the replicas of the paired upstream shard.
If it cannot verify a primary, it uses exponential backoff between discovery attempts, capped at 30 seconds.
Once the downstream primary verifies the upstream shard's primary, it stops discovery, cancels competing reconnect attempts, and ignores late discovery replies.
The upstream cluster handles [replica promotion](#upstream-failover).

Until it can verify a primary, the downstream primary preserves its dataset and upstream replication data, remains read-only, and keeps retrying.
Once it verifies that the original or a newly promoted node is the paired shard's primary, it connects to that node and attempts [partial resynchronization](#resuming-the-replication-stream) using its saved upstream replication data.

```mermaid
---
config:
  theme: base
  themeVariables:
    actorBkg: "#ECECFF"
    actorBorder: "#9370DB"
    actorTextColor: "#000000"
    actorLineColor: "#9370DB"
    noteBkgColor: "#FFF2A8"
    noteBorderColor: "#B58B00"
    noteTextColor: "#332600"
  sequence:
    mirrorActors: false
---
sequenceDiagram
    participant D as Downstream primary
    participant U as Original upstream primary
    participant R as Upstream replicas

    D->>U: Immediate reconnect
    Note over D,U: Reconnect failed

    par Retry original primary
        D->>U: Retry connection via replicationCron
    and Discover the paired shard's current primary
        D->>R: Periodically send CLUSTER MYSHARD to cached replicas
        R-->>D: Primary candidate for the paired shard, if known
    end

    alt Downstream verifies the original primary for the paired shard
        D->>U: PSYNC with saved ID and next offset
    else Upstream cluster promotes a replica and downstream verifies it as the paired shard's primary
        D->>R: PSYNC to the promoted primary with saved ID and next offset
    else No primary verified
        Note over D,U: Stay read-only, retain dataset and upstream replication data, and retry
    end
```

### Upstream failover

The upstream cluster elects and promotes one of its replicas.
As part of Valkey's standard promotion process, the new upstream primary generates a new replication ID and retains the previous ID as its secondary ID, with a fixed `PSYNC` cutoff one byte beyond the last shared offset.
The downstream primary never promotes an upstream node and remains read-only throughout failover.

If the former primary is unreachable or has become a replica, the downstream primary uses `CLUSTER MYSHARD` on reachable cached members of the paired upstream shard to find a candidate, as described in [Prolonged disconnect](#prolonged-disconnect).
Before switching endpoints, the downstream primary runs `CLUSTER INFO CCR` directly on the candidate to verify `role:upstream` and confirm that `local_shard_id` matches the paired upstream shard ID.
It runs `ROLE` on the same connection to confirm that the candidate is the current primary.
If it cannot verify a candidate, it preserves its dataset and upstream replication data and keeps retrying.

After verifying the candidate, the downstream primary switches to the new upstream endpoint and refreshes its cached topology.
It sends `PSYNC` with the saved upstream replication ID and the next byte offset to attempt [partial synchronization](#resuming-the-replication-stream).
The control plane does not need to reissue `CLUSTER SHARDREPLICATE` for an upstream failover.

### Downstream failover

During normal Valkey Cluster failover, a downstream replica becomes the shard's read-only primary.
The shard keeps its ID and CCR pairing.
On demotion, the former primary stops all upstream activity and follows the new downstream primary through ordinary local replication once it can reconnect.

For an active attachment, the new primary takes over upstream replication using the paired shard's topology learned through CCR gossip within the downstream shard.
On promotion, the node uses the topology cache already in memory.
After a process restart, the node restores this cache from `nodes.conf`.
It contacts the cached upstream primary directly and verifies the paired shard ID, upstream CCR role, and primary status as described in [Upstream failover](#upstream-failover).
If the endpoint is unreachable or stale, it queries other cached shard members and keeps the stream closed until it verifies the current upstream primary.

The new downstream primary [resumes replication](#resuming-the-replication-stream) using its own [upstream replication data](#replication).
It resumes periodic topology refresh without requiring the control plane to reissue `CLUSTER SHARDREPLICATE`.

### Resuming the replication stream

Cross-cluster recovery reuses Valkey's standard in-cluster replication protocol and prefers partial synchronization.
After a reconnect, promotion, or restart, the downstream primary verifies the upstream primary for its active attachment.
It uses its own [upstream replication data](#replication) only if it matches both the paired shard and the installed or restored dataset.

With valid upstream replication data, the downstream primary sends `PSYNC` with the saved upstream replication ID and the last applied upstream byte offset plus one.
If the current or retained replication history is compatible and the backlog covers the gap, the upstream primary replies with `+CONTINUE <replid>`.
After upstream failover, the downstream primary learns the new upstream ID from this PSYNC2 handshake before streaming resumes.
The reply carries no offset, so the downstream primary keeps its last applied upstream offset.
The upstream primary replays the missing updates and resumes live streaming.

Without valid upstream replication data, the downstream primary requests a full synchronization with `PSYNC ? -1`.
If the downstream requests a full synchronization or the upstream cannot satisfy a partial synchronization request, the upstream primary replies with `+FULLRESYNC <replid> <offset>` and sends a snapshot.
The downstream primary uses the snapshot to replace the shard's dataset.
Only after the snapshot loads successfully does it record the upstream replication ID and offset from the reply and resume streaming to its replicas.
If the load fails, the downstream primary retries the full synchronization.

## Control plane workflow

### Initial setup

1. Configure the [credentials and permissions](#authentication) for validation and replication.
2. Verify `role:upstream` on every upstream node, then set `cluster-ccr-role downstream` on every downstream node and verify each node's role with `CLUSTER INFO CCR`.
3. Run `CLUSTER SHARDCOMPARE` from the downstream cluster against the upstream cluster.
   Align shard counts and slot ownership as needed and repeat the comparison until it returns `MATCH`.
4. On each paired local primary, run `CLUSTER SHARDREPLICATE` with the pair's `remote_primary_endpoint.ip` and `remote_primary_endpoint.port`.
   The initial full synchronization replaces the downstream shard's dataset.
   `OK` acknowledges only that the connection attempt started.
5. Run `CLUSTER INFO CCR` on both primaries in each shard pair.
   On the upstream primary, record `upstream_replid` and `upstream_repl_offset`.
6. On the downstream primary, verify that `upstream_replid` matches the recorded ID and compare `downstream_applied_repl_offset` with the recorded upstream offset.

### Planned switchover

1. Fence writes on all upstream nodes and let in-flight writes finish while replication continues.
2. Record each upstream primary's replication ID and offset, then wait for its paired downstream primary to apply through that offset on the same history.
3. Run `CLUSTER SHARDREPLICATE NO ONE` on each downstream primary and verify that every shard has detached.
4. Keep the old upstream fenced, enable writes on the new upstream, and follow [Initial setup](#initial-setup) with the clusters reversed.

### Single-node shard recovery

#### Upstream 

If the only node in an upstream shard fails permanently, there is no replica to promote.
The control plane replaces the failed node, verifies the replacement, adds it to the upstream cluster, and assigns it the failed node's slots.
It then reissues `CLUSTER SHARDREPLICATE <upstream-ip> <upstream-port>` on the paired downstream primary using the replacement's IP address and port.
Replication starts over with a full sync from the empty replacement primary.
The original data is lost from both the upstream and downstream shards.

#### Downstream

Control plane launches a new node in the downstream cluster and assigns appropriate slots to it.
It then runs `CLUSTER SHARDRCOMPARE` and `CLUSTER SHARDREPLICATE`.
Replication starts over with a full sync from the upstream.

## Implementation and testing

Implement `CLUSTER SHARDREPLICATE` in `src/cluster_shardreplicate.c` with declarations in `src/cluster_shardreplicate.h`.
Reuse Valkey's replication handshake, backlog, and snapshot transfer.
Each downstream node keeps its [upstream replication data](#replication) separate from its local replication ID.
The live connection's `read_reploff` tracks bytes read and can advance beyond `reploff` while commands await execution.

```c
typedef struct upstreamReplicationData {
    char shard_id[CLUSTER_NAMELEN];
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long reploff; /* Last applied upstream replication offset. */
} upstreamReplicationData;
```

Use Valkey's chained replication path to feed applied bytes into the local backlog and replica connections without adding per-write offset metadata.
While attached, never inject downstream-only bytes such as locally generated `PING` or `REPLCONF GETACK` into this stream, even during disconnect, reconnect, or promotion.
Advance `reploff` only as this node applies complete updates, regardless of how far the connection has read or another node has progressed.
For a transaction, advance the applied upstream offset only when `EXEC` commits the changes.

Include the upstream replication data in RDB auxiliary fields for local full sync and restart, and preserve it in the rewritten AOF base.
On RDB or AOF restart, require a full synchronization unless the recovered upstream shard ID, replication ID, and applied offset match the restored dataset after replay.
The AOF byte count does not measure replication progress.
For an upstream full sync, invalidate the saved upstream replication data before replacing the dataset and record the new values only after the snapshot loads successfully.

### Unit tests

Use GoogleTest in `src/unit/test_cluster_shardreplicate.cpp` to test the command logic directly.

- Read past a complete update into a partial command and verify that only the complete update advances the applied upstream offset.
  Check that `PSYNC` requests the last applied upstream offset plus one.
- Verify that queued commands leave the applied upstream offset unchanged until `EXEC` applies the entire transaction.
- Verify that a repeated attach preserves the upstream replication data, a conflicting attach leaves the active pairing intact, and repeated detach returns `OK` without restarting replication.

### Integration tests

Use `tests/unit/cluster/cluster-shardreplicate.tcl` to test the command against two Valkey clusters.

- Attach and wait for a test key to replicate, then detach and verify that the downstream stays read-only and retains the key and upstream replication data.
- Verify that offsets match across a shard pair after catch-up and that downstream offsets stay fixed while the upstream is disconnected and no buffered bytes remain.
- Pause a downstream replica's local replication, append numbered entries to an upstream list, and promote the lagging replica after the downstream primary applies them.
  Verify that the upstream primary's `sync_partial_ok` increases and the promoted node receives every missing entry exactly once in order.
- Disconnect the downstream until the upstream backlog no longer contains the next byte after its applied upstream offset, then reconnect and verify that `sync_full` increases and the datasets match.
- Restart from RDB and AOF separately and verify that each node resumes from matching upstream replication data or requests a full sync if it cannot recover that data.
- Interrupt a replacement snapshot load and verify that the downstream retries full synchronization before recording new upstream replication data.

## V-next features

- Add optional dual-channel replication for cross-cluster full sync as a possible follow-up shortly after V1.
  Reuse Valkey's existing dual-channel support to receive the snapshot on one connection while buffering new writes on the other.
