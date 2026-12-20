# CCR shard peers

## Table of contents

- [Cluster bus gossip and extensions](#cluster-bus-gossip-and-extensions)
- [Proposed CCR shard peers extension](#proposed-ccr-shard-peers-extension)
- [What a shard advertises](#what-a-shard-advertises)
- [CCR extension payload](#ccr-extension-payload)
- [How nodes converge](#how-nodes-converge)
- [Validation scenarios](#validation-scenarios)

## Cluster bus gossip and extensions

Valkey nodes exchange PING and PONG messages over the cluster bus to check
whether peers are reachable and share what they know about other nodes. Each
message has a fixed header that describes the sender, followed by a sample of
gossip entries with other nodes' addresses and status. 

A sender can append optional extensions after the gossip entries when the
receiver supports them. Each extension has a type, a length, and a payload.
See the [extension type definitions](../src/cluster_legacy.h#L242).

| Cluster bus extension | Payload struct | `nodes.conf` auxiliary field |
| --- | --- | --- |
| `CLUSTERMSG_EXT_TYPE_HOSTNAME` | `clusterMsgPingExtHostname` | Stored as the hostname in the address field. |
| `CLUSTERMSG_EXT_TYPE_HUMAN_NODENAME` | `clusterMsgPingExtHumanNodename` | `nodename` |
| `CLUSTERMSG_EXT_TYPE_FORGOTTEN_NODE` | `clusterMsgPingExtForgottenNode` | No matching auxiliary field. |
| `CLUSTERMSG_EXT_TYPE_SHARDID` | `clusterMsgPingExtShardId` | `shard-id` |
| `CLUSTERMSG_EXT_TYPE_CLIENT_IPV4` | `clusterMsgPingExtClientIpV4` | `client-ipv4` |
| `CLUSTERMSG_EXT_TYPE_CLIENT_IPV6` | `clusterMsgPingExtClientIpV6` | `client-ipv6` |
| `CLUSTERMSG_EXT_TYPE_CLIENT_PORT` | `clusterMsgPingExtClientPort` | `client-tcp-port` |
| `CLUSTERMSG_EXT_TYPE_CLIENT_TLS_PORT` | `clusterMsgPingExtClientTlsPort` | `client-tls-port` |
| `CLUSTERMSG_EXT_TYPE_AVAILABILITY_ZONE` | `clusterMsgPingExtAvailabilityZone` | `availability-zone` |
| `CLUSTERMSG_EXT_TYPE_REPLICA_PRIORITY` | `clusterMsgPingExtReplicaPriority` | `replica-priority` |

When a peer learns a change to a saved field such as availability zone or
replica priority, it updates the sender's node record and schedules a save of
its own `nodes.conf`. The config writer appends applicable auxiliary fields as
comma-separated `key=value` pairs after the hostname position in that node's
address field. For example, the address field can contain
`2001:db8:2::3:6379@16379,cache-b.example,replica-priority=20,availability-zone=zone-1`.
On startup, Valkey parses the fields back into its node records using the
[auxiliary field registry](../src/cluster_legacy.c#L446).

PING and PONG use the same binary layout. The examples below show selected
fields from a heartbeat exchange in a six-node cluster, with readable slot
ranges and flags. The destination is determined by the connection. See the
[`clusterMsg` struct](../src/cluster_legacy.h#L358) for the full header.

The examples use two kinds of IDs, both padded with zeros to 40 characters.

- A **node ID** identifies one Valkey server. Shard A's primary and replica
  have different node IDs, beginning with `shardaprimarynode` and
  `shardareplicanode`. The `sender`, `replicaof`, and gossip `nodename` fields
  contain node IDs.
- A **shard ID** identifies the group that contains the primary and its
  replicas. Both of shard A's nodes advertise the same ID, beginning with
  `sharda`, in the `CLUSTERMSG_EXT_TYPE_SHARDID` extension. The shard keeps that
  ID if the replica is promoted.

### PING from A's primary to A's replica

```json
{
  "header": {
    "sig": "RCmb",
    "type": "PING",
    "sender": "shardaprimarynode00000000000000000000000",
    "port": 6379,
    "cport": 16379,
    "flags": ["PRIMARY", "MYSELF"],
    "currentEpoch": 3,
    "configEpoch": 1,
    "offset": 12000,
    "myslots": "0-5460",
    "count": 3,
    "extensions": 2
  },
  "data": {
    "ping": {
      "gossip": [
        {"nodename": "shardbprimarynode00000000000000000000000", "ip": "2001:db8:2::3", "port": 6379, "flags": ["PRIMARY"]},
        {"nodename": "shardbreplicanode00000000000000000000000", "ip": "2001:db8:2::4", "port": 6379, "flags": ["REPLICA"]},
        {"nodename": "shardcprimarynode00000000000000000000000", "ip": "2001:db8:2::5", "port": 6379, "flags": ["PRIMARY"]}
      ]
    }
  },
  "extension_blocks": [
    {"type": "CLUSTERMSG_EXT_TYPE_AVAILABILITY_ZONE", "length": 16, "availability_zone": "zone-1"},
    {"type": "CLUSTERMSG_EXT_TYPE_SHARDID", "length": 48, "shard_id": "sharda0000000000000000000000000000000000"}
  ]
}
```

### PONG from A's replica to A's primary

The reply carries the replica's own identity, replication offset, gossip
sample, and extensions. Because its sender is a replica, `replicaof` names
the primary, and `myslots` and `configEpoch` describe that primary.

```json
{
  "header": {
    "sig": "RCmb",
    "type": "PONG",
    "sender": "shardareplicanode00000000000000000000000",
    "port": 6379,
    "cport": 16379,
    "flags": ["REPLICA", "MYSELF"],
    "currentEpoch": 3,
    "configEpoch": 1,
    "offset": 11980,
    "myslots": "0-5460",
    "replicaof": "shardaprimarynode00000000000000000000000",
    "count": 3,
    "extensions": 2
  },
  "data": {
    "ping": {
      "gossip": [
        {"nodename": "shardbprimarynode00000000000000000000000", "ip": "2001:db8:2::3", "port": 6379, "flags": ["PRIMARY"]},
        {"nodename": "shardcprimarynode00000000000000000000000", "ip": "2001:db8:2::5", "port": 6379, "flags": ["PRIMARY"]},
        {"nodename": "shardcreplicanode00000000000000000000000", "ip": "2001:db8:2::6", "port": 6379, "flags": ["REPLICA"]}
      ]
    }
  },
  "extension_blocks": [
    {"type": "CLUSTERMSG_EXT_TYPE_AVAILABILITY_ZONE", "length": 16, "availability_zone": "zone-2"},
    {"type": "CLUSTERMSG_EXT_TYPE_SHARDID", "length": 48, "shard_id": "sharda0000000000000000000000000000000000"}
  ]
}
```

Valkey can also send a PONG without a preceding PING to advertise a change promptly.

## Proposed CCR shard peers extension

Cross-cluster replication (CCR) relationships are established at the shard level.
Cluster bus gossip lets the primary and replicas of each shard converge on the
same CCR peer snapshot.

Add a `CLUSTERMSG_EXT_TYPE_CCR_SHARD_PEERS` ping extension alongside extensions
such as `CLUSTERMSG_EXT_TYPE_REPLICA_PRIORITY`. Like replica priority, it
advertises metadata that the sender holds. The receiver uses the existing shard
ID extension in the same message to identify the shard that owns the snapshot.

**CCR gossip stays inside the owning shard.** The upstream cluster and each
downstream cluster run independent cluster buses. A snapshot can describe peers
in another cluster. Its recipients are members of the advertising node's shard
on its local cluster bus.

This branch keeps the snapshot and version in memory. After restart a node
can relearn them from a surviving shard member. If the whole shard restarts,
the snapshot is lost until persistence is integrated separately
([PR 13](https://github.com/dmitrypol/valkey/pull/13)). Pairing commands are
also separate work. Tests use `DEBUG CCR-SHARD-PEERS` to read the binary
payload or submit a change on a primary, which assigns the version locally.

## What a shard advertises

| Local shard role | Peer information |
| --- | --- |
| Upstream | One entry per downstream shard, containing the shard ID and its last known primary's node ID and client endpoint. An upstream shard can serve multiple downstream shards. |
| Downstream | The ID of its one upstream shard and a list of that shard's primary and every known replica. Each entry includes the node ID, client endpoint, and role (`primary` or `replica`). |

A client endpoint consists of an IP address and port. The upstream list lets the
shard locate the primary of each downstream shard. The downstream list lets the
shard locate its upstream even when the upstream primary changes.

## CCR extension payload

### Binary layout

The extension uses the usual cluster bus type and length header. Its payload
starts with a fixed-size payload header followed by a variable-length array of
fixed-size peer records. This flattens the relationships shown in the
[persistence design](https://github.com/dmitrypol/valkey/pull/13) into one list.

```c
/* Cluster bus extensions require a length that is a multiple of 8 bytes.
 * The padding brings the header and each peer record to a multiple of 8 bytes,
 * so the extension stays aligned for any peer count. */
typedef struct {
    char shard_id[40];         /* 40 bytes. */
    char node_id[40];          /* 40 bytes. */
    char ip[46];               /* 46 bytes. NUL-terminated IPv4 or IPv6 literal. */
    uint16_t port;             /* 2 bytes. */
    uint8_t role;              /* 1 byte. 0 = replica, 1 = primary. */
    uint8_t unused[7];         /* 7 bytes of padding. */
} clusterMsgCcrPeer;           /* 136 bytes. */

typedef struct {
    uint64_t version;          /* 8 bytes. */
    uint16_t peer_count;       /* 2 bytes. */
    uint8_t role;              /* 1 byte. 0 = detached, 1 = upstream, 2 = downstream. */
    uint8_t unused[5];         /* 5 bytes of padding. */
    clusterMsgCcrPeer peers[]; /* 136 bytes per peer. */
} clusterMsgPingExtCcrShardPeers; /* 16 bytes plus peer records. */
```

- An upstream shard with two downstream shards sends one CCR extension block
  with `peer_count` set to 2. Its `peers` array contains one record per
  downstream shard, each naming that shard's last known primary.
- A downstream shard following an upstream primary and two replicas sends
  three records, all carrying the same upstream shard ID.
- A detach sends a higher version with role `detached` and zero peer records.

The existing shard ID extension identifies the shard that owns the snapshot.
The IDs inside the peer records identify the remote shards and nodes. The
`port`, `version`, and `peer_count` fields use network byte order on the wire.
The sender zero-fills the padding, and the receiver checks that the payload
length agrees with the peer count before reading any records.

### Downstream example

Downstream Shard 0 follows Upstream Shard in another cluster. A PING from
Downstream Shard 0's primary to its replica carries three extension blocks.
The CCR role describes the advertising shard, so Downstream Shard 0 advertises
`downstream`. Its peer records describe all known members of Upstream Shard,
including its replica. The example shows decoded extension blocks and role
labels.

```json
{
  "extension_blocks": [
    {"type": "CLUSTERMSG_EXT_TYPE_AVAILABILITY_ZONE", "length": 16, "availability_zone": "zone-1"},
    {"type": "CLUSTERMSG_EXT_TYPE_SHARDID", "length": 48, "shard_id": "downstreamshard0000000000000000000000000"},
    {
      "type": "CLUSTERMSG_EXT_TYPE_CCR_SHARD_PEERS",
      "length": 296,
      "version": 7,
      "role": "downstream",
      "peer_count": 2,
      "peers": [
        {
          "shard_id": "upstreamshard000000000000000000000000000",
          "node_id": "upstreamprimarynode000000000000000000000",
          "ip": "2001:db8:1::10",
          "port": 6379,
          "role": "primary"
        },
        {
          "shard_id": "upstreamshard000000000000000000000000000",
          "node_id": "upstreamreplicanode000000000000000000000",
          "ip": "2001:db8:1::11",
          "port": 6379,
          "role": "replica"
        }
      ]
    }
  ]
}
```

Once the replica adopts version 7, its PONG carries the same CCR block alongside
its own availability zone and the shared Downstream Shard 0 ID when replying to
its primary.

### Upstream example

Upstream Shard serves Downstream Shard 0 and Downstream Shard 1 in two separate
downstream clusters. A PING from Upstream Shard's primary to its replica carries
one CCR extension block alongside the usual extensions. The block advertises
the `upstream` role and contains two peer records, one for each downstream
shard's last known primary. The PING stays inside Upstream Shard.

```json
{
  "type": "CLUSTERMSG_EXT_TYPE_CCR_SHARD_PEERS",
  "length": 296,
  "version": 4,
  "role": "upstream",
  "peer_count": 2,
  "peers": [
    {
      "shard_id": "downstreamshard0000000000000000000000000",
      "node_id": "downstream0primarynode000000000000000000",
      "ip": "2001:db8:2::10",
      "port": 6379,
      "role": "primary"
    },
    {
      "shard_id": "downstreamshard1000000000000000000000000",
      "node_id": "downstream1primarynode000000000000000000",
      "ip": "2001:db8:3::10",
      "port": 6379,
      "role": "primary"
    }
  ]
}
```

Once Upstream Shard's replica adopts version 4, it advertises the same CCR
block in its PONGs to members of Upstream Shard.

## How nodes converge

Only the shard primary can originate a CCR pairing change.
`CLUSTER SHARDREPLICATE` runs on the downstream shard's primary. Each primary
increments its shard's snapshot version when it changes the pairing it advertises.

- A sender includes the CCR extension only when the destination is known to
  share its shard ID. The receiver also checks that the sender belongs to its
  shard before adopting the snapshot. Replicas can relay snapshots they have
  learned to other members of the same shard.
- When members disagree about an upstream or downstream pairing, they adopt
  the snapshot with the higher version, including when the current primary
  holds the lower version. Versions are scoped to the owning shard. If two
  snapshots have the same version and differ, a replica follows its current
  primary.
- A promoted replica retains the snapshot it has already learned and uses that
  version for its next update. An update can still be in flight during failover,
  so promotion alone does not guarantee the latest snapshot.

For example, a replica at version 7 is promoted before receiving version 9
from the old primary. The new primary publishes a pairing change as version 8.
If the old primary rejoins as a replica and advertises version 9, the new
primary adopts version 9. Its next local pairing change uses version 10.

The receiver validates the snapshot before adopting it. In
particular, a downstream snapshot must describe one upstream shard with one
primary, and an upstream snapshot may contain only one primary per downstream
shard.

## Validation scenarios

- The downstream primary accepts a valid pairing change, and replicas reject
  pairing commands.
- The CCR extension reaches members of the sender's shard only. Cluster bus
  heartbeats to other shards carry their usual non-CCR data.
- Members with conflicting snapshots converge on the higher version.
- A promoted primary adopts a higher version advertised by a returning replica,
  even after publishing a pairing change with a lower version.
- A downstream snapshot includes the whole upstream membership, and an upstream
  snapshot includes one primary per downstream shard.
- A late or returning replica learns the current snapshot, including a detach.
- A promoted replica keeps the snapshot it learned before failover.
