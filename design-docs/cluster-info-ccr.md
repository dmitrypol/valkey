# CLUSTER INFO CCR

## Purpose

`CLUSTER INFO CCR` is the monitoring and troubleshooting command for cross-cluster replication (CCR), just as `INFO REPLICATION` is for regular primary-replica replication.
It shows the queried node's view of its local shard.

Operators use it to:

- Identify the configured role.
- Check whether the expected peer is attached and connected.
- Track synchronization.
- Diagnose replication lag.

### Reporting scope

- The reply describes the queried node's local view of its shard.
- The CCR role is node-local configuration, and each CCR attachment connects a pair of shards.
- Shards in the same cluster can be attached, disconnected, or unattached independently.
- The control plane chooses the intended shard pairs and verifies each attachment by querying the participating shard primaries.
  It combines those replies to decide whether the cluster-wide CCR setup is complete.

### One shard pair across two clusters

Each cluster contains multiple shards.
The diagram shows one shard in each cluster.

```mermaid
block-beta
    columns 7
    upstream["Upstream cluster"]:3 space downstream["Downstream cluster"]:3
    upstreamShard["Upstream shard"]:3 space downstreamShard["Downstream shard"]:3
    upstreamReplica["Local replica"] upstreamLocal<["Local"]>(left) upstreamPrimary["Primary"] crossCluster<["CCR stream"]>(right) downstreamPrimary["Primary"] downstreamLocal<["Local"]>(right) downstreamReplica["Local replica"]
    upstreamOthers["Additional shards …"]:3 space downstreamOthers["Additional shards …"]:3

    classDef upstreamHeader fill:#163B62,stroke:#163B62,color:#FFFFFF
    classDef downstreamHeader fill:#15574C,stroke:#15574C,color:#FFFFFF
    classDef upstreamNode fill:#E8F2FC,stroke:#688CB3,color:#163B62
    classDef downstreamNode fill:#E6F4EE,stroke:#609789,color:#15574C
    classDef primary stroke-width:2px
    classDef localLink fill:#E5E7EB,stroke:#64748B,color:#263548
    classDef ccrLink fill:#244DBC,stroke:#173A92,stroke-width:2px,color:#FFFFFF
    classDef otherShards fill:#F5F7FA,stroke:#8795A5,stroke-dasharray:4 3,color:#3D4B5C
    class upstream upstreamHeader
    class downstream downstreamHeader
    class upstreamShard,upstreamPrimary,upstreamReplica upstreamNode
    class downstreamShard,downstreamPrimary,downstreamReplica downstreamNode
    class upstreamPrimary,downstreamPrimary primary
    class upstreamLocal,downstreamLocal localLink
    class crossCluster ccrLink
    class upstreamOthers,downstreamOthers otherShards
```

## Command and reply format

- `CLUSTER INFO CCR` returns the `# CCR` section from any cluster-enabled node.
- Bare `CLUSTER INFO` always appends that section after the existing cluster fields, including when the queried shard has no CCR attachments.
  Both forms use the same formatter and field definitions.
- The reply follows the INFO text format with CRLF-delimited `key:value` lines and numbered entries with comma-delimited attributes.
- The examples abbreviate shard, node, and replication IDs to their first four hexadecimal characters.

The command reads local state.
It makes no remote requests, refreshes no topology, and changes no replication state.

`INFO REPLICATION` continues to describe the node's ordinary replication relationships within its own cluster.
A downstream primary will report `role:downstream` in the CCR section and will not show up in `INFO REPLICATION`.
Check both views when diagnosing lag.
A downstream primary can be caught up with its upstream while a local replica is behind, and local replicas can be caught up with their primary while the cross-cluster link is down.

### Fields shared with INFO REPLICATION

These fields use the same names and meanings as `INFO REPLICATION`, applied to the CCR stream:

- Upstream backlog: `repl_backlog_active`, `repl_backlog_size`, `repl_backlog_first_byte_offset`, and `repl_backlog_histlen`.
- Downstream full sync: `last_successful_sync_duration_ms`.
- Numbered downstream entries: `ip`, `port`, `state`, `offset`, and `lag`.

See the [Valkey INFO command reference](https://valkey.io/commands/info/) for their definitions.

### Common fields

| Field | Meaning |
| --- | --- |
| `role` | The queried node's configured `cluster-ccr-role`, either `upstream` (default) or `downstream`. |
| `local_shard_id` | The local shard identity, which stays stable through a local primary election. |
| `connected_downstreams` | Number of downstream shards with a live CCR receiver connection to the queried node. |

Like `connected_slaves` in `INFO REPLICATION`, the count is present on every node that returns the section.
A local replica or a downstream primary with only an incoming stream reports zero.

The `role` describes node configuration.
A node can have the default upstream role with zero downstream connections.
A node configured as downstream can have no upstream attachment, for example before setup or after detach.
An attached downstream shard can lose upstream connection and retain the same upstream shard attachment.
A role change and an attachment change are separate operations.
In particular, the role proposal allows a node to switch to downstream to fence writes while it still has outgoing attachments.
During that transition the reply shows the current role and any outgoing connections that still exist.
Report incoming and outgoing state from their respective sources.

## Upstream view

- An upstream shard reports zero when it has no connected downstream shards.
- An upstream shard may feed one shard in different downstream clusters.
- Upstream primary reports its own live downstream connections as `downstream0`, `downstream1`, and so on.
  Each row identifies the downstream shard and its connected primary.
  A downstream counts once as soon as it has a numbered row, including during full sync.
  The row's `state` uses the `INFO REPLICATION` vocabulary to distinguish synchronization from online streaming.
  Numbering starts at zero in each reply, as in `INFO REPLICATION`.
  Use the shard ID to correlate entries between calls, because node IDs and positions can change after failover or disconnect.

```text
# CCR
role:upstream
local_shard_id:ab70…
upstream_replid:6f03…
upstream_replid2:4ac1…
upstream_repl_offset:9200
upstream_second_repl_offset:8801
repl_backlog_active:1
repl_backlog_size:1048576
repl_backlog_first_byte_offset:8001
repl_backlog_histlen:1200
connected_downstreams:2
downstream0:shard_id=d41a…,node_id=d101…,ip=2001:db8:1::10,port=6379,state=online,offset=9100,lag=1
downstream1:shard_id=e72c…,node_id=e201…,ip=2001:db8:2::10,port=6379,state=online,offset=8750,lag=2
```

| Fields | Meaning and availability |
| --- | --- |
| `upstream_replid` | Replication ID of the upstream source's current history. |
| `upstream_replid2` | Replication ID of the previous history, used to check whether a downstream can resume after failover. |
| `upstream_repl_offset` | Current byte offset of the upstream source stream. |
| `upstream_second_repl_offset` | Highest offset a partial resynchronization request can use with the previous replication ID. |
| `repl_backlog_active`, `repl_backlog_size`, `repl_backlog_first_byte_offset`, `repl_backlog_histlen` | [Shared replication fields](#fields-shared-with-info-replication) reported once for the upstream source stream. |
| `downstreamN` | One entry per live outgoing CCR connection, with the downstream shard ID and its connected primary's node ID alongside the [shared replication fields](#fields-shared-with-info-replication). |

The upstream view also includes the [common fields](#common-fields).
Calculate byte lag against a compatible source history.

### Upstream with no downstreams

`CLUSTER INFO CCR` returns the CCR section on an upstream even before any downstream shard attaches.
Like `INFO REPLICATION` on a standalone primary, it reports the source role, replication history, offsets, backlog fields, and a connected receiver count of zero.
It also reports the local shard ID.
Numbered downstream entries appear only while receivers are connected.
If the source has no active backlog, the reply still reports the configured capacity with the active flag, first byte offset, and history length set to zero.

```text
# CCR
role:upstream
local_shard_id:ab70…
upstream_replid:6f03…
upstream_replid2:0000…
upstream_repl_offset:0
upstream_second_repl_offset:-1
repl_backlog_active:0
repl_backlog_size:1048576
repl_backlog_first_byte_offset:0
repl_backlog_histlen:0
connected_downstreams:0
```

## Downstream view

- A downstream shard has at most one upstream attachment.
- Every member can report its locally saved upstream shard ID and its cached membership for that shard.
  The cache contains the upstream primary and any upstream replicas known to that node at the time.
  The downstream primary follows one current upstream primary.
  It reports the source it is actually streaming from separately from the cached member roles.

```text
# CCR
role:downstream
local_shard_id:d41a…
upstream_shard_id:ab70…
upstream_link_status:up
upstream_source_node_id:a010…
upstream_replid:6f03…
downstream_read_repl_offset:9180
downstream_applied_repl_offset:9100
last_successful_sync_duration_ms:1240
upstream_sync_in_progress:0
upstream_topology_age_seconds:0
upstream_node_count:2
upstream_node0:node_id=a010…,role=primary,ip=2001:db8::10,port=6379
upstream_node1:node_id=a011…,role=replica,ip=2001:db8::11,port=6379
connected_downstreams:0
```

| Fields | Meaning and availability |
| --- | --- |
| `upstream_shard_id` | The one configured upstream shard, visible while attached even if the stream is down. |
| `upstream_node_count` | Number of known upstream members, including zero when the cache is empty. |
| `upstream_nodeN` | Cached member's node ID, last known role, address and port. |
| `upstream_topology_age_seconds` | Whole seconds since the downstream primary last verified the upstream topology, or `-1` if it has not yet verified it. |
| `upstream_link_status` | `up` when the CCR receiver is connected and streaming, or `down` otherwise. |
| `upstream_source_node_id` | ID of the connected upstream source while the link is up. |
| `upstream_link_down_since_seconds` | Seconds since the link went down, or `-1` if unknown. |
| `upstream_replid` | Upstream replication history associated with the reported offsets, when available. |
| `downstream_read_repl_offset` | Position through which the receiver has read bytes from the upstream stream. |
| `downstream_applied_repl_offset` | Position through which upstream operations have been applied to the dataset. |
| `upstream_sync_in_progress` | `1` during full-sync transfer, or `0` otherwise. |

- Number cached members from zero in each reply and use node IDs to correlate them between replies.
- Cached topology and the live link can change independently.
- A local replica reports its cached members and omits `upstream_topology_age_seconds` because only the downstream primary runs discovery.
  After attachment, restart, or promotion, the primary reports `-1` until its first successful topology verification.
  A successful refresh resets the age to zero even when membership is unchanged.
  A failed refresh leaves the last successful verification time unchanged.
- Same pattern as in `INFO REPLICATION` for an attached receiver's offsets while connecting, disconnected, or performing a full sync.
  Report the current stream's read and applied offsets when available, then fall back to the cached stream's offsets.
  If neither is available, report `1` for both offsets, matching the ordinary replication default.
  Report the replication ID only when it corresponds to the reported stream position.
- During a full-sync transfer, report the same progress fields as `INFO REPLICATION`, using `upstream_sync_` in place of `master_sync_`.
  Snapshot transfer counters describe the transfer, and stream offsets describe read and applied replication progress.
- Use the applied offset to check catch-up while streaming on compatible replication history.

An attached local replica reports only its own saved attachment and cached topology.
Live link fields, the read offset, and transfer measurements belong to the node receiving the upstream stream.

### Downstream after detach

Run `CLUSTER SHARDREPLICATE NO ONE` on the downstream primary to stop its incoming CCR stream.
The shard keeps its data, local replicas, and configured CCR role.
After detach, the reply shows the common fields.

## Temporary disconnect and reconnect

A temporary disconnect preserves the downstream's attachment to the same upstream shard.
Each primary reports its own local view, so their replies can briefly differ while they detect the disconnect or reconnect.

### While the link is down

| Queried primary | What the reply shows |
| --- | --- |
| Upstream | Removes the numbered row for the disconnected shard and reduces `connected_downstreams`. |
| Downstream | Keeps the saved `upstream_shard_id` and cached members, reports `upstream_link_status:down`, and omits the live source node ID. |

The upstream reply lists live connections only.
The control plane can compare those rows with its intended downstream shard pairs to identify missing connections.

The downstream reports how long the link has been down and uses its cached stream offsets when available.
In this example the link has been down for three seconds and the last successful topology refresh was twelve seconds ago.

```text
# CCR
role:downstream
local_shard_id:d41a…
upstream_shard_id:ab70…
upstream_link_status:down
upstream_link_down_since_seconds:3
upstream_replid:6f03…
downstream_read_repl_offset:9180
downstream_applied_repl_offset:9100
last_successful_sync_duration_ms:1240
upstream_sync_in_progress:0
upstream_topology_age_seconds:12
upstream_node_count:2
upstream_node0:node_id=a010…,role=primary,ip=2001:db8::10,port=6379
upstream_node1:node_id=a011…,role=replica,ip=2001:db8::11,port=6379
connected_downstreams:0
```

### After streaming resumes

| Queried primary | What the reply shows |
| --- | --- |
| Upstream | Counts the connected downstream shard again and restores its numbered row with the connected downstream primary, connection state, and acknowledgment metrics. |
| Downstream | Reports `upstream_link_status:up`, the connected source node ID, and the current read and applied offsets. |

The upstream shard ID stays the same across the reconnect.
The source node ID can change if the upstream shard elected a new primary.
The upstream can assign the receiver a different numbered position, so match the row by shard ID.
The downstream drops `upstream_link_down_since_seconds` when streaming resumes.
Reconnecting the stream alone does not reset `upstream_topology_age_seconds`.

If the downstream needs a full sync after reconnecting, it reports sync progress during snapshot transfer.
The resumed streaming view appears once the stream is active.

The same downstream after a partial resynchronization, with selected fields shown:

```text
upstream_shard_id:ab70…
upstream_link_status:up
upstream_source_node_id:a010…
upstream_replid:6f03…
downstream_read_repl_offset:9300
downstream_applied_repl_offset:9280
upstream_sync_in_progress:0
```

## Network addresses

| Replication path | Expected deployment | Supported address families |
| --- | --- | --- |
| Within a cluster | IPv4 | IPv4 or IPv6 |
| Between clusters | IPv6 | IPv4 or IPv6 |

Each replication path can use whichever address family is reachable between its peers.
The reply reports peer addresses and ports as separate fields.
All node addresses in the CCR examples use IPv6 and port 6379.
IPv6 and IPv4 can be configured by control plane using `CONFIG SET cluster-announce-client-ipv6` or `ipv4`

## Troubleshoot a shard pair

Query either a primary or a replica in the upstream or downstream shard with `valkey-cli` or control-plane tooling.
For live CCR connection status and replication offsets, query the current shard primaries.

1. Match the shard pair in both directions.
   - From the downstream, match its `upstream_shard_id` to the upstream's `local_shard_id`.
   - From the upstream primary, use `connected_downstreams` for the count and match each `downstreamN` entry's `shard_id` to that downstream `local_shard_id`.
   - A downstream with a saved upstream attachment and a down link has no live row on the upstream once it detects the disconnect.
2. Check synchronization and progress.
   If a full sync is underway, follow transfer progress.
   During streaming, compare `downstream_applied_repl_offset` with `upstream_repl_offset` on compatible replication history.
   Use acknowledgment age on the upstream to see when it last heard from the receiver.
3. To check whether a local replica is also caught up, inspect `INFO REPLICATION` on the downstream shard.
   This covers the second replication hop from the downstream primary to its local replicas.

## State sources and dependencies

| State | Source |
| --- | --- |
| Node-local role and shard identity | `cluster-ccr-role` and the local cluster node's shard ID. |
| Saved attachment and remote topology | The queried node's own CCR peer records. |
| Peer records and integration references | Use [CCR topology gossip](https://github.com/dmitrypol/valkey/pull/14) and [CCR nodes.conf persistence](https://github.com/dmitrypol/valkey/pull/13) to inform the integration. |
| Live outgoing connections and source backlog | CCR sender connection state and the actual source replication stream. |
| Live incoming connection, transfer, and offsets | CCR receiver state on the node running the incoming connection. |

The initial implementation ships fields backed by real runtime state.
Start with the common fields, using the default upstream role until the role configuration is available.
Add peer, link, or progress fields as their production state sources become available.
The debug fixture supplies simulated inputs to Tcl tests only.

## Validation for implementation

### Tcl integration tests

Use the cluster tests under `tests/unit/cluster/` to run both command forms against real shard primaries and replicas.
Check the replies as attachments and connections change.

| Scenario | Expected reply |
| --- | --- |
| Default upstream primary before attachment | The CCR section includes role, shard ID, source replication history, backlog, and a zero connection count with no numbered downstream entries. |
| Receive-only downstream before attachment | The node reports its role, shard ID, and zero connected downstreams. |
| Upstream primary with two connected downstream shards | Two numbered rows with distinct shard IDs and the correct acknowledged offsets and lag. |
| Connected downstream performing full sync | The downstream has a numbered row and counts once, with its state showing synchronization. |
| Downstream disconnect | Removing a connection removes its row and lowers the count. |
| Downstream reconnect | The upstream row and count return, and the downstream reports the live source and offsets once streaming resumes. |
| Ordinary local replicas | Ordinary local replicas are excluded. |
| Downstream with an upstream primary and replicas | One upstream shard ID and one numbered entry per cached member. |
| Live upstream source | The live source ID, if present, is the node supplying the stream. |
| Link down and cached membership retained | The downstream keeps `upstream_shard_id`, reports `upstream_link_status:down`, and omits the live source node ID. |
| `upstream_topology_age_seconds` | The downstream primary reports elapsed seconds, a local replica omits the field, and a promoted replica reports `-1` until it verifies the topology. |
| Numbered entries | Each list starts at zero, and assertions match peers by shard or node ID across replies. |
| Offsets while disconnected | The attached receiver reports cached read and applied offsets, or the ordinary replication defaults when the cache is unavailable. |
| Local replica queried or promoted | The replica reports its own saved state and zero connected downstreams before promotion. |
| Local replica takes over a connection | Live fields appear as it takes over a connection. |
| Full sync | Verify the transfer progress fields and the read and applied offsets with and without cached stream state. |
| Detach | The reply drops the incoming attachment, topology, and stream fields. |
| Role change with existing outgoing connections | The role changes immediately in the reply. |
| Outgoing connections after role change | Live downstream rows remain visible for as long as those connections are active. |
| Command forms | Compare the explicit CCR reply to the CCR section in bare `CLUSTER INFO` on attached and unattached shards. |
| Compatibility | Check the existing cluster fields and INFO parsing, and verify the response to an unsupported argument. |

#### Temporary debug fixture

Use a temporary `DEBUG CCR-INFO` hook to exercise the reply before the CCR transport is available.
The hook supplies structured CCR reporting inputs for the node receiving the debug command.
Both forms of `CLUSTER INFO` still use the same reply formatter and the node's real local shard ID.
The fixture leaves cluster membership and replication connections alone.

| Hook | Effect |
| --- | --- |
| `DEBUG CCR-INFO SET <scenario>` | Replace the node's test reporting inputs with the named scenario. |
| `DEBUG CCR-INFO CLEAR` | Discard the test inputs and return to reporting actual local state. |

| Scenario | Reporting inputs |
| --- | --- |
| `upstream-two-downstreams` | Two connected downstream primaries with distinct shard IDs, replication offsets, and acknowledgment ages. |
| `upstream-one-downstream` | The same source history with just one connected downstream, so Tcl can verify that a row and the count disappear. |
| `downstream-streaming` | A saved upstream shard with a cached primary and replica, a live source ID, and read and applied offsets. |
| `downstream-disconnected` | The link has been down for three seconds, the topology was verified twelve seconds ago, and the applied offset is retained. |
| `downstream-syncing` | A full sync with transfer progress and `upstream_topology_age_seconds` set to `-1` until verification. |
| `downstream-unattached` | A downstream role with no upstream attachment or live CCR fields. |

Tcl starts real cluster nodes and tests the default reply before setting a fixture.
For each scenario, Tcl calls the public commands and checks the returned fields.
To test the reporting transitions, switch between the streaming, disconnected, and unattached fixtures on the same node.
Register fixture cleanup before setting it, and clear it before running tests that depend on actual state.
Once the CCR transport is available, replace fixture-driven scenarios with real attachment and connection transitions before removing the hook.

### GoogleTest unit tests

Use `src/unit/` for any new logic that can be exercised independently of cluster nodes, such as deciding which fields to emit when source state is missing.
Keep assertions about live links, topology changes, and command replies in the Tcl tests.

## Possible future features

V1 uses a single CCR hop from the current upstream shard primary to the downstream shard primary.
The following extensions are outside the V1 scope and may be supported in a future version.

- **Chained CCR.** A shard receives a CCR stream from an upstream shard and serves a CCR stream to another downstream shard.
- **CCR from an upstream replica.** A downstream shard follows a replica in its attached upstream shard. [Replica sources proposal](https://github.com/valkey-io/valkey/issues/6002)
