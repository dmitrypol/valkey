# CLUSTER SHARDCOMPARE

## Table of contents

- [Command behavior](#command-behavior)
  - [Typical flow](#typical-flow)
  - [Timeouts and remote errors](#timeouts-and-remote-errors)
  - [Authentication](#authentication)
  - [Malformed replies and incomplete slot maps](#malformed-replies-and-incomplete-slot-maps)
- [Comparison results](#comparison-results)
  - [Match](#match)
  - [Shard count mismatch](#shard-count-mismatch)
  - [Slot mismatch](#slot-mismatch)
  - [Zero-slot shards](#zero-slot-shards)
- [Control plane workflow](#control-plane-workflow)
  - [Control plane re-checks for slot alignment](#control-plane-re-checks-for-slot-alignment)
  - [Align slot ownership before enabling CCR](#align-slot-ownership-before-enabling-ccr)
- [Implementation and testing](#implementation-and-testing)
  - [Unit tests](#unit-tests)
    - [Command and reply parsing](#command-and-reply-parsing)
    - [Shard pairing and migration plans](#shard-pairing-and-migration-plans)
    - [Remote errors and timeouts](#remote-errors-and-timeouts)
  - [Integration tests](#integration-tests)
- [V-next features](#v-next-features)

## Command behavior

`CLUSTER SHARDCOMPARE` is a read-only command that compares shard counts and slot assignments across two Valkey clusters.
The number of nodes per shard does not affect the comparison.

```text
CLUSTER SHARDCOMPARE <remote-host> <remote-port> [AUTH <remote-user> <remote-password>] [TIMEOUT <milliseconds>]
```

The **local cluster** receives the command and is where any recommended slot migrations would take place.
The **remote cluster** supplies the reference slot layout through the node at `<remote-host>` and `<remote-port>`.

For cross-cluster replication (CCR), operators typically run the command on the downstream cluster and use the upstream cluster as the reference.
The command can run on either cluster regardless of its replication role.

### Typical flow

The control plane or valkey-cli connects to a local cluster node at `192.0.2.10:6379`.
It passes the remote node's address `2001:db8::20` and port `6379` as the reference endpoint.

```sh
valkey-cli -3 -h 192.0.2.10 -p 6379 CLUSTER SHARDCOMPARE 2001:db8::20 6379
```

```mermaid
sequenceDiagram
    participant CP as Control plane
    participant D as Downstream node
    participant U as Upstream node

    CP->>D: CLUSTER SHARDCOMPARE with remote address
    Note over D,U: One deadline. Report timeouts by step.
    D->>U: Connect
    Note over CP,D: If connection fails, return connection error
    D->>U: Authenticate
    Note over CP,D: If rejected, return authentication error
    D->>U: CLUSTER SHARDS
    Note over CP,D: If the command fails, return CLUSTER SHARDS error
    U-->>D: Shard topology and slot ranges
    D->>D: Diff upstream slot ranges against local shard topology
    D-->>CP: Return comparison result
```

### Timeouts and remote errors

The local node makes one attempt per `CLUSTER SHARDCOMPARE` request.
The command uses a named constant for its default timeout of 5,000 milliseconds (5 seconds).
The control plane can override this default for one request with `TIMEOUT <milliseconds>`.
The timeout must be a positive integer in milliseconds.
The local node rejects repeated `TIMEOUT` options, invalid values, and values that would overflow the deadline calculation before opening a remote connection.

A single timeout covers connection setup, optional authentication, and receipt of the complete `CLUSTER SHARDS` reply.
The local node uses nonblocking I/O so it can execute other clients' commands while the caller waits.

If the connection fails or the timeout expires, the local node discards any partial reply and returns a retryable command error identifying the failed step.
Control plane can retry the comparison with the same endpoint or another node in the remote cluster.

If the caller disconnects, the request can still finish or time out.
The local node discards any subsequent reply without accessing the disconnected client.
On success, error, or timeout, the local node closes the remote connection, cancels any pending timer, and releases the request state exactly once.

### Authentication

The optional `AUTH` arguments supply credentials for the remote cluster.
Control plane authenticates to the local node as `<local-user>` with `<local-password>`.
The local user needs permission to run `CLUSTER SHARDCOMPARE`.
Control plane supplies `<remote-user>` and `<remote-password>` as arguments to `CLUSTER SHARDCOMPARE`.

```text
AUTH <local-user> <local-password>
CLUSTER SHARDCOMPARE 2001:db8::20 6379 [AUTH <remote-user> <remote-password>]
```

Before validating the command arguments, `CLUSTER SHARDCOMPARE` calls `redactClientCommandArgument()` for each supplied remote username and password.
This keeps both credentials out of the command log even if validation fails.

The local node connects to `[2001:db8::20]:6379` and authenticates with the remote credentials.
The remote user needs permission to run `CLUSTER SHARDS`.
After the remote node replies `OK`, the local node sends `CLUSTER SHARDS` on the same connection.

```text
AUTH <remote-user> <remote-password>
CLUSTER SHARDS
```

If the caller omits `AUTH`, the local node sends `CLUSTER SHARDS` without authenticating to the remote cluster.
If the remote node rejects authentication or `CLUSTER SHARDS`, the local node reports the error to the caller.

### Malformed replies and incomplete slot maps

Before pairing shards, the local node validates the remote `CLUSTER SHARDS` reply.
It rejects malformed replies, including incomplete slot range pairs and overlapping or out-of-bounds ranges.
Both the local and remote maps must cover all 16,384 slots, even when individual shards own zero slots.

If validation fails, `CLUSTER SHARDCOMPARE` returns a RESP error identifying the affected cluster and the reason.
The control plane receives no comparison status or migration plan and must obtain a valid comparison before starting migrations.

These examples show how `valkey-cli` displays validation errors.

```text
(error) ERR Incomplete remote slot map: slot 8192 has no owner
(error) ERR Incomplete local slot map: slot 8192 has no owner
```

## Comparison results

| Status | When to return it |
| --- | --- |
| `MATCH` | The shard counts and the assignment of slots to shards match. |
| `SHARD_COUNT_MISMATCH` | The two clusters have different numbers of shards. |
| `SLOT_MISMATCH` | The shard counts match, but the assignment of slots to shards differs. |

Each pair includes a `remote_primary_endpoint` map, even for zero-slot shards.
Its `ip` field contains the primary's advertised IP string, and its integer `port` field comes from `port` for TCP or `tls-port` for TLS.
Identify the primary by role in the same `CLUSTER SHARDS` reply.
After `MATCH`, the control plane passes `ip` and `port` from `remote_primary_endpoint` to `CLUSTER SHARDREPLICATE` on the paired local primary.

The examples show the proposed replies as displayed by `valkey-cli -3` but command will also support RESP2.
The examples use readable labels padded with zeros to the 40-character width of a Valkey shard ID.
Each pair shares a letter, as in `local-A` and `remote-A`.
Actual shard IDs are hexadecimal.

### Match

Return the shard counts, the matched shard pairs, and an empty migration list.
The control plane confirms the match across multiple nodes before enabling CCR.

```text
1# "status" => "MATCH"
2# "shard_counts" =>
   1# "local" => (integer) 3
   2# "remote" => (integer) 3
3# "shard_pairs" =>
   1) 1# "local_shard_id" => "local-A000000000000000000000000000000000"
      2# "remote_shard_id" => "remote-A00000000000000000000000000000000"
      3# "remote_primary_endpoint" =>
         1# "ip" => "2001:db8::20"
         2# "port" => (integer) 6379
   2) 1# "local_shard_id" => "local-B000000000000000000000000000000000"
      2# "remote_shard_id" => "remote-B00000000000000000000000000000000"
      3# "remote_primary_endpoint" =>
         1# "ip" => "2001:db8::21"
         2# "port" => (integer) 6379
   3) 1# "local_shard_id" => "local-C000000000000000000000000000000000"
      2# "remote_shard_id" => "remote-C00000000000000000000000000000000"
      3# "remote_primary_endpoint" =>
         1# "ip" => "2001:db8::22"
         2# "port" => (integer) 6379
4# "mismatched_slot_count" => (integer) 0
5# "recommended_slot_migrations" => (empty array)
```

### Shard count mismatch

Return both shard counts and skip shard pairing.
Control plane will need to update either upstream or downstream cluster to have the same number of shards.  

```text
1# "status" => "SHARD_COUNT_MISMATCH"
2# "shard_counts" =>
   1# "local" => (integer) 2
   2# "remote" => (integer) 3
```

### Slot mismatch

Return the shard counts, the shard pairs, and the slot ranges that would migrate within the local cluster to match the remote layout.
Each migration specifies an inclusive slot range and its source and target shards in the local cluster.
Merge adjacent slots into a single range only when they move from the same source shard to the same target shard.
The reply can recommend multiple noncontiguous ranges between the same two shards.

Every slot shared by a local shard and its remote partner can stay on its current local shard.
Sort the local shards lexicographically by shard ID before comparing slot assignments.
To reduce slot movement, first pair shards that own identical sets of slots.
Then repeatedly select the unpaired local and remote shards that share the most slots.
Break ties lexicographically by local shard ID, then by remote shard ID.
Each shard appears in exactly one pair.

Sort `shard_pairs` lexicographically by `local_shard_id` alone.
Sort `recommended_slot_migrations` by source shard ID, then target shard ID, then numeric start slot.

```text
1# "status" => "SLOT_MISMATCH"
2# "shard_counts" =>
   1# "local" => (integer) 3
   2# "remote" => (integer) 3
3# "shard_pairs" =>
   1) 1# "local_shard_id" => "local-A000000000000000000000000000000000"
      2# "remote_shard_id" => "remote-A00000000000000000000000000000000"
      3# "remote_primary_endpoint" =>
         1# "ip" => "2001:db8::20"
         2# "port" => (integer) 6379
   2) 1# "local_shard_id" => "local-B000000000000000000000000000000000"
      2# "remote_shard_id" => "remote-B00000000000000000000000000000000"
      3# "remote_primary_endpoint" =>
         1# "ip" => "2001:db8::21"
         2# "port" => (integer) 6379
   3) 1# "local_shard_id" => "local-C000000000000000000000000000000000"
      2# "remote_shard_id" => "remote-C00000000000000000000000000000000"
      3# "remote_primary_endpoint" =>
         1# "ip" => "2001:db8::22"
         2# "port" => (integer) 6379
4# "mismatched_slot_count" => (integer) 12
5# "recommended_slot_migrations" =>
   1) 1# "start_slot" => (integer) 8192
      2# "end_slot" => (integer) 8199
      3# "source_local_shard_id" => "local-B000000000000000000000000000000000"
      4# "target_local_shard_id" => "local-A000000000000000000000000000000000"
   2) 1# "start_slot" => (integer) 9000
      2# "end_slot" => (integer) 9003
      3# "source_local_shard_id" => "local-B000000000000000000000000000000000"
      4# "target_local_shard_id" => "local-A000000000000000000000000000000000"
```

### Zero-slot shards

During CCR scale-out, the control plane can add new shards in both upstream and downstream clusters before migrating any slots.
The control plane establishes replication for the new shards while they still own zero slots.

`CLUSTER SHARDCOMPARE` counts zero-slot shards and suggests one-to-one pairs when the total shard counts match.

`CLUSTER SHARDREPLICATE` enforces one-to-one pairing at attachment time, including when invoked directly through `valkey-cli`.
If two zero-slot shards in the same downstream cluster try to attach to the same upstream zero-slot shard, at most one attachment can succeed, even when the requests arrive concurrently.

## Control plane workflow

The control plane is responsible for matching the local shard count to the remote shard count and aligning the local slots / shards with the remote cluster.
After adjusting the shard count, the control plane runs the comparison again to obtain any recommended slot migrations.
The control plane orchestrates those migrations between shards in the local cluster.

### Control plane re-checks for slot alignment

Nodes can temporarily report different slot assignments while topology changes propagate.
Before considering the clusters aligned or starting any slot migration, the control plane runs `CLUSTER SHARDCOMPARE` from multiple downstream nodes against multiple upstream nodes.
If the comparisons agree that the slots are aligned, the control plane skips migration.
If they identify the same misaligned ranges and agree on the source and target shards, the control plane can proceed with those moves.
If the results disagree, the control plane waits for the topology to converge and repeats the checks.

### Align slot ownership before enabling CCR

The diagram shows the downstream slot layout before and after applying the recommended migrations from the Slot mismatch example. 
In the diagram, downstream A, B, and C are the local shards, and upstream A, B, and C are their remote partners.

```mermaid
block-beta
    columns 4
    H["Shard"] U["Upstream"] B["Downstream before"] A["Downstream after"]
    SA["A"] UA["0–5460, 8192–8199, 9000–9003"] BA["0–5460"] AA["0–5460, 8192–8199, 9000–9003"]
    SB["B"] UB["5461–8191, 8200–8999, 9004–10922"] BB["5461–10922"] AB["5461–8191, 8200–8999, 9004–10922"]
    SC["C"] UC["10923–16383"] BC["10923–16383"] AC["10923–16383"]
    M["Move 12 slots: 8192–8199 and 9000–9003 from downstream B to downstream A"]:4
    classDef upstream fill:#eaf2f6,stroke:#7996a6,color:#142b3b
    classDef downstream fill:#e6f4f0,stroke:#699e91,color:#143b32
    classDef neutral fill:#f6f8f9,stroke:#a9bac1,color:#263e49
    classDef before fill:#f1edfa,stroke:#b4a4c9,color:#173247
    class U,UA,UB,UC upstream
    class A,AA,AB,AC downstream
    class H,SA,SB,SC,M neutral
    class B,BA,BB,BC before
```

The downstream control plane sends `CLUSTER MIGRATESLOTS` to the primary of shard B and passes the node ID of the primary of shard A as the destination. 

```text
CLUSTER MIGRATESLOTS SLOTSRANGE 8192 8199 9000 9003 NODE <target-primary-node-id>
```

The control plane waits for the migration to succeed using `CLUSTER GETSLOTMIGRATIONS`. 
It then reruns `CLUSTER SHARDCOMPARE` to confirm `MATCH` before proceeding with setting up CCR. 
Additionally `CLUSTER SHARDREPLICATE` will execute `CLUSTER SHARDCOMPARE` before enabling CCR to ensure that slots are still aligned to shards.  

## Implementation and testing

`CLUSTER SHARDCOMPARE` is implemented in `src/cluster_shardcompare.c` and `src/cluster_shardcompare.h`.
Changes in other files will be limited to what is needed to integrate the feature.

### Unit tests

Use GoogleTest in `src/unit/test_cluster_shardcompare.cpp` to test the business logic in `src/cluster_shardcompare.c` directly.
For `CLUSTER SHARDCOMPARE`, test command parsing, remote reply handling, shard pairing, and migration planning independently.
Pass sample `CLUSTER SHARDS` replies directly to the parser and build the local slot map from test data.

#### Command and reply parsing

| Test cases | Expected behavior |
| --- | --- |
| Valid remote address and port, with and without `AUTH` and `TIMEOUT` | Parse the supplied options and apply the default timeout when omitted. |
| `TIMEOUT 1` | Accept the smallest valid timeout of one millisecond. |
| Zero, negative, fractional, nonnumeric, or overflowing timeouts, or repeated `TIMEOUT` options | Return a command error before opening a connection. |
| Invalid ports, incomplete options, or unknown arguments | Return a command error before opening a connection. |
| Valid shard maps with reordered fields, different replica counts, or additional node metadata | Extract the same shard IDs and slot assignments regardless of node order or metadata. |
| Zero-slot shards, single-slot ranges, disjoint ranges, and slots 0 and 16383 | Preserve every shard and both inclusive endpoints of each range. |
| Malformed replies, unexpected field types, incomplete range pairs, reversed bounds, overlaps, or out-of-range slots | Return a parsing or validation error without a partial migration plan. |
| Gaps in local or remote slot coverage | Identify the affected cluster and unassigned slot. |

#### Shard pairing and migration plans

- Verify `MATCH` returns one-to-one pairs, zero mismatched slots, and an empty migration list.
- Verify `SHARD_COUNT_MISMATCH` returns both counts and skips pairing, including when an extra shard owns zero slots.
- For `SLOT_MISMATCH`, check the expected pairs, source and target shard IDs, and inclusive ranges for each test case.
- Pair identical slot sets first, then favor the most shared slots and exercise ties, including multiple zero-slot shards.
- Shuffle the input order and verify that the same pairs and migrations appear in the same order.
- Split a contiguous range into adjacent ranges in the input and verify that both representations produce the same merged migration plan.
- Verify that a gap or a change in source or target shard starts a new range.
- Verify that each mismatched slot moves exactly once and that the sum of the range lengths equals `mismatched_slot_count`.
- Apply each plan to the local test map and compare again to verify `MATCH` with no further moves.

#### Remote errors and timeouts

Use a fake connection and a controllable clock to exercise the request without a live server or real delays.

- Simulate connection refusal, authentication rejection, and permission errors from `CLUSTER SHARDS`.
- Verify that the local node sends `CLUSTER SHARDS` only after successful authentication when credentials are supplied.
- Expire the deadline during connection setup, authentication, and receipt of a partial shard map in separate tests.
- Verify that each step consumes the same timeout budget, including when the caller overrides the default.
- On failure, verify that the local node closes the connection, discards partial data, and returns one error identifying the failed step.
- Deliver a late reply after a timeout and verify that it cannot produce a second response or trigger a retry.

### Integration tests

Use Tcl tests in `tests/` to run `CLUSTER SHARDCOMPARE` against two Valkey clusters and verify the RESP2 and RESP3 replies.
Cover remote authentication, permission errors, connection failures, and timeouts.
Verify that the command log redacts both remote credentials on success and on argument validation failure.
While the remote reply is pending, verify that another client can still run commands on the local node.

## V-next features

- Reject endpoints that belong to the local cluster, including nodes in the same shard whose slot sets match.
  Query the supplied endpoint with `CLUSTER MYID` and reject the comparison if the returned node ID appears in the local cluster's membership table.
- Retry the connection to the remote node after a transient connection failure.
