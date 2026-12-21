# Node-local role for cross-cluster replication

## Table of contents

- [CCR role configuration](#ccr-role-configuration)
- [Standalone nodes](#standalone-nodes)
- [Downstream behavior](#downstream-behavior)
  - [Allowed client commands](#allowed-client-commands)
  - [Restricted client commands](#restricted-client-commands)
  - [Allowed cluster commands](#allowed-cluster-commands)
  - [Restricted cluster commands](#restricted-cluster-commands)
  - [Failover](#failover)
- [Role transitions](#role-transitions)
  - [Upstream to downstream](#upstream-to-downstream)
  - [Downstream to upstream](#downstream-to-upstream)
- [Control plane responsibilities](#control-plane-responsibilities)
- [V2](#v2)

## CCR role configuration

This will introduce a new `MODIFIABLE_CONFIG` `cluster-ccr-role`.
On a node running in cluster mode, the control plane can change it without restarting Valkey.
It is an enum that accepts exactly two values.

| Command                                          | Primary behavior                                                                        |
| ---                                              | ---                                                                                     |
| `CONFIG SET cluster-ccr-role upstream` (default) | Preserve normal client writes and slot management.                                      |
| `CONFIG SET cluster-ccr-role downstream`         | Reject client writes and operator requests to change slot assignments or migrate slots. |

The default `upstream` role does not imply active CCR.
It covers cases with no attached downstream shards, so there is no separate `none` role.

The control plane sets each downstream node to `downstream` role before running `CLUSTER SHARDREPLICATE` for downstream cluster's shard so that write restrictions are in effect when synchronization begins.

The role is node-local.
The control plane explicitly sets it on each cluster-enabled node and verifies it with `CONFIG GET cluster-ccr-role`.
For V1 nodes do not propagate the role through gossip.

On a cluster-enabled node, `CONFIG SET cluster-ccr-role` is idempotent.
Setting the current role returns `OK` without changing state or repeating role-transition effects, so the control plane can safely retry the command.

## Standalone nodes

On a standalone node (when CLUSTER MODE is disabled), the CCR role has no effect.
Like other cluster settings, it remains readable.
`CONFIG GET cluster-ccr-role` returns the configured value, or `upstream` if no role is configured.

Before applying any changes, `CONFIG SET` checks the target node's existing `server.cluster_enabled` flag.
A standalone node rejects `CONFIG SET cluster-ccr-role` for either value, even when the requested value matches the configured role.
All settings in the request remain unchanged.

When starting Valkey with `valkey.conf` that has `cluster-enabled no`, Valkey accepts either `cluster-ccr-role` value at startup and reports it via `CONFIG GET`, while standalone write behavior remains unchanged.
Basically it's ignored similar to general pattern with valid cluster config options specified in `valkey.conf` when running in standalone mode.
Setting `cluster-ccr-role invalid-value` in `valkey.conf` causes Valkey to refuse to start, even when `cluster-enabled no`.

## Downstream behavior

Downstream nodes continue normal cluster-bus PING/PONG heartbeats and gossip and participate in failover within their cluster.

### Allowed client commands

Downstream nodes accept ordinary client reads and administrative commands that preserve data, such as `INFO` and `CLUSTER INFO`.

### Restricted client commands

Use Valkey's existing client write check to reject commands whose effective flags include `CMD_WRITE`.
This applies to transactions, scripts, and functions.
Examples include:

- `SET` and `RESTORE` create or replace key values.
- `LPOP` modifies a list by removing its first element.
- `DEL` removes keys and `EXPIRE` changes their lifetime.
- `FLUSHDB` and `FLUSHALL` clear databases, and `MIGRATE` transfers keys between nodes.

Continue to apply writes from either upstream or in-cluster replication.

### Allowed cluster commands

Downstream nodes allow these commands:

- `CLUSTER MEET` introduces a new member to the cluster.
- `CLUSTER REPLICATE` attaches a replica to a primary in the same cluster.
- `CLUSTER FAILOVER` promotes a replica within its shard, preserving the shard's existing slots.
- `CLUSTER FORGET` lets the control plane remove replicas.
  Removing a node that still owns slots is part of shard recovery.
- `CLUSTER GETSLOTMIGRATIONS` reports migration status without changing it.
- `CLUSTER INFO` reports cluster health and state.
  Other read-only diagnostics remain available.

### Restricted cluster commands

Downstream nodes reject these commands:

- `CLUSTER ADDSLOTS` and `CLUSTER ADDSLOTSRANGE` assign slots to the node.
- `CLUSTER DELSLOTS` and `CLUSTER DELSLOTSRANGE` remove slot assignments.
- `CLUSTER FLUSHSLOTS` removes all slots assigned to the node.
- `CLUSTER SETSLOT` changes slot ownership or migration state.
  This includes `STABLE`, which clears the slot's importing or migrating state.
- `CLUSTER MIGRATESLOTS` starts a slot migration.
- `CLUSTER CANCELSLOTMIGRATIONS` interrupts active slot migrations.
- `CLUSTER RESET` is blocked on every downstream node, including replicas.
  Both `SOFT` and `HARD` clear the slot map and make the node forget all other cluster members.
  On a replica, they also flush its data and turn it into an empty primary.

Reject `CLUSTER SYNCSLOTS ESTABLISH` when it would start a live slot migration.
Internal replication and AOF replay remain allowed.

### Failover

Control plane can add a replacement as a replica in the same shard and promote it with `CLUSTER FAILOVER`.
Slot ownership passes from the old primary to the new primary, while the shard's slot ranges stay the same.
No separate operator slot assignment or resharding is required.

If a single-node downstream shard fails, the control plane replaces the server and runs `CLUSTER MEET`.
CP also assigns slots to the new node and sets `cluster-ccr-role downstream`.  
CP runs `CLUSTER SHARDREPLICATE` pointing to the IP of the upstream shard primary.  
The failed node gets restored data via replication from upstream shard.  

## Role transitions

### Upstream to downstream

Allow the change even if the node has CCR attachments to downstream shards.
This supports switchover to fence upstream nodes to stop writes.

- During a slot migration, `CONFIG SET cluster-ccr-role downstream` returns an error identifying the active slot migration.
  The node remains `upstream`.
  This also applies if any slot is in the legacy `IMPORTING` or `MIGRATING` state.
  The control plane must finish or cancel the migration before retrying.

  ```text
  ERR CONFIG SET failed (possibly related to argument 'cluster-ccr-role') - Cannot switch to downstream while a slot migration is active.
  ```

- Let executing client writes finish before the change takes effect.
  Once the change succeeds, reject client writes that have not started executing, including queued or blocked writes.

### Downstream to upstream

Reject the change while the node has a configured CCR upstream shard.
The control plane must explicitly break CCR relationship with `CLUSTER SHARDREPLICATE NO ONE` for the shard before setting `cluster-ccr-role upstream`.
That will be done as part of promoting downstream cluster during disaster recovery scenarios.

```text
ERR CONFIG SET failed (possibly related to argument 'cluster-ccr-role') - Cannot switch to upstream while an upstream CCR attachment is configured.
```

## Control plane responsibilities

- Before setting up CCR, the control plane sets and verifies `cluster-ccr-role downstream` on every primary and replica across all shards in the downstream cluster.
- With a writable startup file `CONFIG REWRITE` saves the current `cluster-ccr-role` to `valkey.conf`
- Separately control plane will be storing the fact that this is a downstream cluster in its own datastore.
- When adding / replacing nodes CP configures each node in a downstream shard with the same `cluster-ccr-role downstream`.

**Downstream role configuration**

```mermaid
---
config:
  theme: base
  themeVariables:
    actorBkg: "#eaf2f6"
    actorBorder: "#94b2c1"
    actorTextColor: "#173247"
    signalColor: "#395666"
    signalTextColor: "#173247"
    noteBkgColor: "#e5f3ef"
    noteTextColor: "#173247"
    noteBorderColor: "#8abdb2"
  sequence:
    mirrorActors: false
---
sequenceDiagram
    participant C as Control plane
    participant D as Downstream node
    loop Each primary and replica in the downstream cluster
        C->>D: CONFIG SET cluster-ccr-role downstream
        opt Writable startup configuration
            C->>D: CONFIG REWRITE
        end
        C->>D: CONFIG GET cluster-ccr-role
        D-->>C: downstream
    end
```

## V2

V2 will propagate the CCR role through gossip.
Should propagation stay within a shard or span the entire cluster?
