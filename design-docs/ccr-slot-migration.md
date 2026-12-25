# Cross Cluster Replication (CCR) and Atomic Slot Migration (ASM)

In all examples, **Source A** is the primary that initially owns slot 1.
**Target B** is the primary that receives the keys and takes ownership of the slot.
The only connection between clusters is replication, there is no cross cluster gossip.

## Table of contents

- [How ASM works](#how-asm-works)
- [Replication during ASM](#replication-during-asm)
- [CCR with local replication](#ccr-with-local-replication)
- [CCR with ASM](#ccr-with-asm)
- [Rollback during ASM](#rollback-during-asm)
- [Control plane responsibilities](#control-plane-responsibilities)
- [Production code and test hooks](#production-code-and-test-hooks)
- [Open questions and risks](#open-questions-and-risks)
- [References](#references)

## How ASM works

**Atomic** means the whole slot changes owners in one step.
Source A serves slot 1 while Target B builds a hidden copy.
The operator or control plane must run `CLUSTER MIGRATESLOTS` on the primary
of shard A (Source A). Use `CLUSTER SHARDS` to find the node ID of the primary
of shard B (Target B). The two slot numbers specify the first and last slots to move.
A replica [rejects the command](../tests/unit/cluster/cluster-migrateslots.tcl#L349)
with `ERR Slot migration can only be used on primary nodes.`

```text
CLUSTER MIGRATESLOTS SLOTSRANGE 1 1 NODE <Target-B-node-id>
```

Valkey uses [`CLUSTER SYNCSLOTS`](../docs/commands/cluster-syncslots.md) internally
to coordinate the move. After the control plane starts the migration, Source A
[sends this command](../src/cluster_migrateslots.c#L1685) to Target B before
copying any keys.

```text
CLUSTER SYNCSLOTS ESTABLISH SOURCE <A-node-id> NAME <MIG_ID> SLOTSRANGE 1 1
```

Target B [registers the import](../src/cluster_migrateslots.c#L738) using
the source node ID, migration ID and slot range. Later, the two primaries
use `SYNCSLOTS` to coordinate the write pause and ownership transfer.

In `CLUSTER SYNCSLOTS`, **failover** means the final handoff of slot ownership from Source A to Target B.
Target B sends `CLUSTER SYNCSLOTS REQUEST-FAILOVER` to Source A.
Source A replies with `CLUSTER SYNCSLOTS FAILOVER-GRANTED`, giving Target B permission to claim the slot.

```mermaid
sequenceDiagram
    participant C as Control plane
    participant A as Source A
    participant B as Target B
    Note over A: Owns slot 1
    C->>A: CLUSTER MIGRATESLOTS SLOTSRANGE 1 1 NODE B
    A->>B: CLUSTER SYNCSLOTS ESTABLISH SOURCE A NAME <MIG_ID> SLOTSRANGE 1 1
    A->>B: CLUSTER SYNCSLOTS ACK
    A->>B: Copy a snapshot of all keys in the slots
    Note over A: Still accepts writes
    A->>B: CLUSTER SYNCSLOTS SNAPSHOT-EOF
    B->>A: CLUSTER SYNCSLOTS REQUEST-PAUSE
    Note over A: Wait until the pending write buffer is small enough
    rect rgb(255, 244, 215)
    Note over A: Pause client writes on Source A
    A->>B: Finish streaming changes made since the snapshot
    A->>B: CLUSTER SYNCSLOTS PAUSED
    B->>A: CLUSTER SYNCSLOTS REQUEST-FAILOVER
    A->>B: CLUSTER SYNCSLOTS FAILOVER-GRANTED
    Note over B: Claim slot 1 and serve clients
    B-->>A: Cluster bus PONG announcing ownership
    Note over A: Record Target B as owner and release the pause
    end
    Note over A: Remove the keys in the migrated slots
    Note over A: Resume writes for remaining slots
    Note over A: Redirect slot 1 to Target B
```

In the diagram, `A` and `B` stand for node IDs and `MIG_ID` stands for the migration ID.
Target B [requests the pause](../src/cluster_migrateslots.c#L882) as soon as it
receives `SNAPSHOT-EOF`. Source A can continue streaming changes until it pauses.

The shaded interval shows the [write pause on Source A](../src/cluster_migrateslots.c#L1741)
for a successful move. It covers all slots on Source A. Source A keeps the
pause through the grant and [releases it when ownership changes](../src/cluster_migrateslots.c#L2096)
once no other migration needs it. Target B handles new writes to slot 1.

***Additional migration commands***

| Command | Send to | What it does |
| --- | --- | --- |
| [`CLUSTER GETSLOTMIGRATIONS`](../docs/commands/cluster-getslotmigrations.md) | Source A, Target B or Target B's replicas | Lists active and recent jobs on that node. Match the job name to follow the export on Source A and the import on Target B. |
| [`CLUSTER CANCELSLOTMIGRATIONS`](../docs/commands/cluster-cancelslotmigrations.md) | Source A | Cancels **all active migrations started on Source A**, including moves to other targets. |

## Replication during ASM

Source A sends the snapshot and subsequent changes directly to Target B over
a migration connection between the two primaries. Each primary continues to
replicate to its own shard's replicas.

```mermaid
block-beta
    columns 3
    A["Source A primary"] space B["Target B primary"]
    space space space
    AR["Shard A replicas"] space BR["Shard B replicas"]

    A -- "Migration connection" --> B
    A -. "Replication connection" .-> AR
    B -. "Replication connection" .-> BR

    classDef primaryA fill:#dbeafa,stroke:#4678ab,stroke-width:2px,color:#163958,font-size:22px
    classDef replicaA fill:#eef5fc,stroke:#99b6d2,color:#304e6e,font-size:22px
    classDef primaryB fill:#e9e4fa,stroke:#8069ae,stroke-width:2px,color:#40305e,font-size:22px
    classDef replicaB fill:#f5f2fc,stroke:#b6a8d5,color:#584972,font-size:22px
    class A primaryA
    class AR replicaA
    class B primaryB
    class BR replicaB
```

**Shard A.** While Source A owns slot 1, it sends client writes to its replicas
as usual. For example, if a client increments a counter during the copy,
Source A replicates the increment to its replicas and also sends it to Target B
after the snapshot.

**Shard B.** Target B [forwards the commands it applies](../src/replication.c#L1080)
to its replicas on their existing replication stream. `CLUSTER SYNCSLOTS ESTABLISH`
tells the replicas which slots to hide during the import. If the snapshot
contains a counter at 10, Target B and its replicas each apply the increment
once and reach 11.

**After takeover.** Target B's replicas learn two things through separate channels.

- **Slot ownership.** Target B broadcasts a `PONG` on the cluster bus with its
  updated slot map and configuration epoch. Its replicas [update their slot maps](../src/cluster_legacy.c#L4884)
  to show that their primary, Target B, now owns slot 1.
- **Key visibility.** Target B sends [`CLUSTER SYNCSLOTS FINISH STATE SUCCESS NAME <MIG_ID>`](../src/cluster_migrateslots.c#L1204)
  on its replication stream after the imported data. When each replica applies
  that record, it [clears the importing flag](../src/cluster_migrateslots.c#L2672)
  and stops hiding the keys from commands such as `SCAN` and `KEYS`.

Once Source A learns that Target B owns slot 1, it [deletes its old keys](../src/cluster_legacy.c#L3664)
and replicates those deletions to shard A's replicas. New writes go to Target B.

**Replica lag during ASM.** Even within a single cluster, replication is
asynchronous. Source A [grants the handoff](../src/cluster_migrateslots.c#L1784)
without waiting for its replicas to acknowledge. A replica that still has
the old slot map and data can briefly return a stale value after Target B
takes ownership.

## CCR with local replication

Each upstream primary sends the same ordered updates to its local replicas
over **local replication streams** and to its paired downstream primary over
a **CCR stream**. Each downstream primary applies the updates and replicates
them to its own local replicas.

**Both local replication and CCR are asynchronous.** Each stream can lag
independently. This design accepts temporarily stale reads while downstream
primaries and local replicas catch up.

```mermaid
block-beta
    columns 5
    block:UP:2
        columns 3
        space U["Upstream cluster"] space
        URA["Shard A<br/>replica"] space UA["Shard A<br/>primary"]
        URB["Shard B<br/>replica"] space UB["Shard B<br/>primary"]
    end
    space
    block:DOWN:2
        columns 3
        space D["Downstream cluster"] space
        DA["Shard A<br/>primary"] space DRA["Shard A<br/>replica"]
        DB["Shard B<br/>primary"] space DRB["Shard B<br/>replica"]
    end

    UA -. "Local replication" .-> URA
    UB -. "Local replication" .-> URB
    UA -- "CCR stream A" --> DA
    UB -- "CCR stream B" --> DB
    DA -. "Local replication" .-> DRA
    DB -. "Local replication" .-> DRB

    style UP fill:#f3f7fc,stroke:#7397bd,stroke-width:2px,rx:12,ry:12
    style DOWN fill:#f1f9f6,stroke:#68a28f,stroke-width:2px,rx:12,ry:12
    classDef clusterHeading fill:none,stroke:none,color:#20384d,font-size:26px,font-weight:bold
    class U,D clusterHeading
    classDef primaryA fill:#dbeafa,stroke:#4678ab,stroke-width:2px,color:#163958,font-size:22px
    classDef replicaA fill:#eef5fc,stroke:#99b6d2,color:#304e6e,font-size:22px
    classDef primaryB fill:#e9e4fa,stroke:#8069ae,stroke-width:2px,color:#40305e,font-size:22px
    classDef replicaB fill:#f5f2fc,stroke:#b6a8d5,color:#584972,font-size:22px
    class UA,DA primaryA
    class URA,DRA replicaA
    class UB,DB primaryB
    class URB,DRB replicaB
```

## CCR with ASM

The control plane runs `CLUSTER MIGRATESLOTS` once, on upstream Source A.
Each downstream cluster receives the data over its existing CCR streams.
**Downstream Target B initiates the local handoff** when it applies the successful import result from upstream Target B. 
Downstream Source A still owns slot 1 at that point.
Downstream Source A never migrates keys to B.  
Downstream Source A deletes keys when it receives replication from upstream but doesn’t change ownership.
Upstream source does not send equivalent of CLUSTER SYNCSLOTS FINISH STATE SUCCESS on its replication stream.
FINISH is emitted by the target upon completing import.
When downstream B requests the slot, A stops serving it and grants the handoff, then B claims ownership.
Then downstream B gossips within downstream cluster that it now owns the slot.

The diagram follows one move of slot 1. Each participant is a primary.
Source cleanup (deleting keys) and the downstream handoff can finish in either order. During
the shaded interval, downstream Source A has stopped serving slot 1 and
downstream Target B is taking ownership.

```mermaid
sequenceDiagram
    box rgb(235, 243, 252) Upstream cluster
        participant UA as Source A
        participant UB as Target B
    end
    box rgb(232, 247, 240) Downstream cluster
        participant DA as Source A
        participant DB as Target B
    end
    Note over DA,DB: A serves slot 1
    UA->>UB: CLUSTER SYNCSLOTS ESTABLISH<br/>SOURCE A NAME <MIG_ID><br/>SLOTSRANGE 1 1
    UB->>DB: CCR B · Forward<br/> CLUSTER SYNCSLOTS ESTABLISH<br/> SOURCE A NAME <MIG_ID> SLOTSRANGE 1 1
    Note over DB: Track slot 1 by <MIG_ID><br/>B and its replicas<br/>hide incoming keys
    UA->>UB: Slot 1 snapshot and changes
    UA->>DA: CCR A · Writes to slot 1
    UB->>DB: CCR B · Imported keys and changes
    Note over UA,UB: Target B claims slot 1 upstream
    par Source cleanup
        UB-->>UA: Upstream cluster bus PONG
        UA->>DA: CCR A · DEL or UNLINK
        Note over DA: Delete keys only<br/>Ownership is unchanged
    and Target handoff
        UB->>DB: CCR B:<br/> CLUSTER SYNCSLOTS FINISH STATE SUCCESS NAME <MIG_ID>
        DB->>DA: Request slot 1 for MIG_ID
        rect rgb(255, 244, 215)
        Note over DA: A's primary stops<br/>serving slot 1
        Note over DA: Delete remaining keys
        DA-->>DB: Grant slot 1 for <MIG_ID>
        Note over DB: B claims slot 1<br/>and serves reads
        end
        DB-->>DA: Downstream cluster bus PONG
    end
```

**What each CCR stream carries**

- **CCR stream A.** Upstream Source A continues replicating writes to
  downstream Source A. Clients can still read slot 1 from downstream shard A.
- **CCR stream B.** Upstream Target B forwards `CLUSTER SYNCSLOTS ESTABLISH`,
  followed by the snapshot data and subsequent changes. Downstream Target B
  records the migration ID and slot ranges and forwards the import to local replicas.
  **Target B and its replicas keep the imported keys hidden from readers until
  the downstream handoff completes.**

**How downstream Target B takes ownership**

1. **Receive the upstream result.** After claiming slot 1, upstream Target B
   [sends `CLUSTER SYNCSLOTS FINISH STATE SUCCESS NAME <MIG_ID>`](../src/cluster_migrateslots.c#L1204) 
   to local replicas and downstream.
   Downstream Target B matches the ID to the import it has applied. It continues
   applying later writes to the hidden copy while it waits for the grant.
   Passing this success record straight through to its replicas would expose
   the keys too early, so it delays their local `FINISH` until it claims the slot.
2. **Request the slot.** Downstream Target B looks up the current owner of
   slot 1 in its own cluster map and sends downstream Source A direct request
   with the migration ID, slot range and intended new owner. The keys have
   already traveled over CCR stream B. The downstream source and target primaries exchange
   only the request and grant for this handoff.
3. **Grant the slot.** Downstream Source A verifies it still owns the range.
   The primary stops serving reads for that range, removes any remaining keys
   and replicates the cleanup. It records the grant and replies to Target B
   **without waiting for replica acknowledgments**. The grant can proceed even
   if the slot is empty or cleanup commands have yet to arrive on CCR stream A.
4. **Claim and announce.** After receiving the matching grant, downstream
   Target B claims slot 1 with a new local configuration epoch. It makes the
   imported keys visible, sends the successful `FINISH` to its replicas and
   broadcasts a `PONG` on the downstream cluster bus. Other downstream nodes
   update their slot maps. Source A redirects clients with stale maps to Target B
   using `MOVED`.

**What clients see when the streams lag**

**Stale replica reads can occur with or without CCR.** As in
[single-cluster ASM](#replication-during-asm), a client may read `11` from
Target B and then read `10` from a lagging replica of Source A. This design
accepts that temporary inconsistency.

**CCR adds a separate timing issue.** Downstream Source A can receive cleanup
commands on stream A before downstream Target B receives `FINISH` on stream B.

Upstream Source A [deletes its old keys](../src/cluster_legacy.c#L3676) after
learning of the upstream takeover. Downstream Source A applies the resulting
[`DEL` or `UNLINK` commands](../src/db.c#L2131) as they arrive. These commands
carry no migration ID. Only the local handoff changes which node serves slot 1.

| Which arrives first on downstream Source A? | Effect on a read of the counter |
| --- | --- |
| The replicated deletion | Source A still owns slot 1 but can return a missing key. After the handoff, Target B returns correct data. |
| The handoff request | Source A removes its remaining copy before granting the slot. Deleting an already absent key on A has no effect. Target B's copy is unaffected. |

This design accepts **temporary false misses** while the streams catch up.
The window can last as long as stream B is delayed. Between Source A stopping
reads and Target B claiming the slot, clients may need to retry.

If stream A is still replaying earlier writes when the grant arrives, those
writes must stay invisible on downstream Source A. Target B already received
their effects through the import. 

**Interrupted handoff.** If downstream Target B receives `CLUSTER SYNCSLOTS
FINISH STATE FAILED NAME <MIG_ID>`, it discards the matching hidden import.
Downstream Source A keeps ownership. If a grant reply is lost, Target B
retries the same request. Source A repeats its recorded
grant without reopening reads or deleting keys again. A delayed request from
an earlier migration must never remove keys from a later move.

## Rollback during ASM

Source A keeps its keys while Target B builds the hidden copy. If the move
fails or is canceled before Source A grants takeover, Valkey [cleans up the
import automatically](atomic-slot-migration.md#33-automatic-rollback).
The control plane has no keys to move back.

| When the move stops | What happens | What the control plane does |
| --- | --- | --- |
| Before the grant | Source A keeps slot 1 and releases any write pause for this move. Target B discards the incomplete copy. | Check `CLUSTER GETSLOTMIGRATIONS` on both primaries. Retry after cleanup if needed. |
| The connection drops after the grant | Target B may already own slot 1. Source A [waits for the ownership update or the pause timeout](../src/cluster_migrateslots.c#L2597). | Check both jobs and wait for `CLUSTER SHARDS` on both sides to agree on the owner before retrying. |
| Target B has claimed slot 1 | Target B serves the slot and may have accepted new writes. Cancellation cannot undo the transfer. | To move slot 1 back, start a new `CLUSTER MIGRATESLOTS` on Target B with Source A as the destination. |

If Target B fails over during cleanup, its promoted replica removes the
unowned keys and sends `CLUSTER SYNCSLOTS FINISH` to its replicas.

## Control plane responsibilities

The control plane starts the migration upstream and verifies the result in each cluster.

1. Run `CLUSTER MIGRATESLOTS` on upstream Source A. The downstream clusters handle the handoff automatically.
2. Use `CLUSTER GETSLOTMIGRATIONS` to check that the migration succeeded on upstream Source A and Target B.
3. Before moving the same slots again, use `CLUSTER SHARDS` in the upstream
   cluster and each downstream cluster to verify that the expected shard owns
   the slots. See [Open questions and risks](#open-questions-and-risks) if the handoff stalls.

## Production code and test hooks

- [`src/cluster_migrateslots.c`](../src/cluster_migrateslots.c) will manage the downstream import state and coordinate the request, grant, and claim. The target keeps the import hidden until it can claim the slot after a matching grant.
- [`src/cluster_legacy.c`](../src/cluster_legacy.c) will handle slot ownership checks and the source-side grant, including removing the source's remaining keys and returning the same grant on retry without repeating cleanup.

In the prototype, the [Tcl test](../tests/unit/cluster/ccr-slot-migration.tcl) relays the upstream replication records and drives the handoff through `DEBUG SLOTMIGRATION CCR-IMPORT`, `CCR-REQUEST`, `CCR-GRANT`, and `CCR-CLAIM`. The production CCR path will call the handoff logic directly. If a test still needs to drive a specific stage, [`src/debug.c`](../src/debug.c) can expose it through a thin wrapper around the same logic.

## Open questions and risks

If the downstream handoff stalls after upstream B claims slot 1, the upstream
move stands and CCR continues streaming writes. Downstream A may still serve
the slot after deleting its keys while downstream B hides the imported copy.
Clients can keep seeing missing keys even after replication catches up.

- **Detection.** A downstream can miss `FINISH` during a full sync. Should each
  downstream confirm completion to upstream B, or should the control plane
  check every downstream and raise an alarm if confirmation is missing?
- **Concurrent migrations.** Canceling all migrations on Source A can interrupt
  unrelated moves. Which new moves should pause, what happens to jobs already
  running, and when can the batch resume?
- **Recovery.** Should Valkey reconcile automatically or should an operator
  trigger recovery? How can B verify the upstream assignment and its local
  data before claiming the slot? A full sync alone cannot repair the slot map.
- **Lost grants.** If A fails over after granting the slot, its replacement
  may have no record of the grant. How can it safely handle a retry without
  reopening reads or deleting keys from a later move?

## References

- [ASM design](atomic-slot-migration.md)
- [Start a migration on Source A](../src/cluster_migrateslots.c#L1380) and [establish the import on Target B](../src/cluster_migrateslots.c#L738)
- [Handle the pause request on Source A](../src/cluster_migrateslots.c#L1749), [claim the slot on Target B](../src/cluster_migrateslots.c#L1088) and [finish the export on Source A](../src/cluster_migrateslots.c#L2096)
- [Command examples and integration tests](../tests/unit/cluster/cluster-migrateslots.tcl)
