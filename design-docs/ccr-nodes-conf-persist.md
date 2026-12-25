# CCR examples stored in nodes.conf

**Compatibility.** This format is for future Valkey versions that include CCR.
It is not backward compatible: Valkey versions without CCR treat the unknown `ccr` field as a corrupt `nodes.conf` and refuse to start.
Downgrading a node whose `nodes.conf` contains `ccr` fields is not supported.

Node and shard IDs are 40-character IDs in lowercase letters and digits, named by role and padded with zeros.
The two clusters each have shard A for slots 0–8191 and shard B for slots 8192–16383.
The primary and replica of each shard store the same remote topology.

The per-node walkthrough covers shard A. Each node line shows `ccr=<encoded JSON>` in place of the full value, and the decoded JSON follows it.
The combined views include all cluster nodes. Only rows for the local shard carry a percent-encoded `ccr` value.
The IDs are valid, so the examples load as written.

## How the server handles the `ccr` field

**Encoding.** The value is compact JSON, percent-encoded.
Letters, digits, `-`, `_` and `.` are written as-is and every other byte as `%XX`.
The server writes uppercase hex and accepts either case on load.
`%00` is rejected.
The encoded value can be at most 64 KiB.

**Shape.** A row with a `ccr` field holds exactly one of two forms:

- `{"upstream":<shard>}`: one upstream shard.
  Its `nodes` list has one or more members, and exactly one of them has role `primary`.
- `{"downstreams":[<shard>,...]}`: zero or more downstream shards.
  Each one lists only its last known primary, as a single member with role `primary`.

A shard has exactly the keys `shard-id` and `nodes`.
A member has exactly the keys `node-id`, `role` (`primary` or `replica`), `ip` and `port`.
Keys can appear in any order, but no key can repeat and no other key is allowed.
JSON whitespace and string escapes are not supported.

**Value rules.** Shard and node IDs are 40 characters of lowercase letters and digits.
Within one row, no shard ID and no node ID can appear twice.
`ip` must be an IPv4 or IPv6 literal, because hostnames are not accepted.
`port` must be from 1 to 65535.

**Invalid values.** If any `ccr` value is malformed or breaks these rules, or a row has more than one `ccr` field, the server logs a corrupted cluster config file and refuses to start.
That includes an upstream list saved with no primary or with two primaries.

**Where it lives.** The server only stores the value it loaded and writes it back unchanged on every config save.
`CLUSTER NODES` does not show it.

## Current limitations

- Nothing sets or updates `ccr` while the server runs.
  The value comes only from an existing `nodes.conf`.
- The field is not gossiped, so a peer row's value is never refreshed from that peer.
- When a peer is removed, for example with `CLUSTER FORGET`, its `ccr` value is lost.
- `CLUSTER RESET`, soft or hard, clears this node's `ccr` value.
  Reset also removes every peer row along with its value.

## Downstream view

This is the view from downstream shard A's primary. Only shard A's primary and replica
include `ccr` data about their upstream shard.
The planned CCR gossip is shard-local, so shard B rows show only normal cluster metadata.

```text
downstreamaprimarynode000000000000000000 198.51.100.20:6379@16379,down-a-primary.example,shard-id=downstreamsharda000000000000000000000000,ccr=%7B%22upstream%22%3A%7B%22shard-id%22%3A%22upstreamsharda00000000000000000000000000%22%2C%22nodes%22%3A%5B%7B%22node-id%22%3A%22upstreamaprimarynode00000000000000000000%22%2C%22role%22%3A%22primary%22%2C%22ip%22%3A%222001%3Adb8%3A1%3A%3A10%22%2C%22port%22%3A6379%7D%2C%7B%22node-id%22%3A%22upstreamareplicanode00000000000000000000%22%2C%22role%22%3A%22replica%22%2C%22ip%22%3A%222001%3Adb8%3A1%3A%3A11%22%2C%22port%22%3A6379%7D%5D%7D%7D myself,master - 0 0 1 connected 0-8191
downstreamareplicanode000000000000000000 198.51.100.21:6379@16379,down-a-replica.example,shard-id=downstreamsharda000000000000000000000000,ccr=%7B%22upstream%22%3A%7B%22shard-id%22%3A%22upstreamsharda00000000000000000000000000%22%2C%22nodes%22%3A%5B%7B%22node-id%22%3A%22upstreamaprimarynode00000000000000000000%22%2C%22role%22%3A%22primary%22%2C%22ip%22%3A%222001%3Adb8%3A1%3A%3A10%22%2C%22port%22%3A6379%7D%2C%7B%22node-id%22%3A%22upstreamareplicanode00000000000000000000%22%2C%22role%22%3A%22replica%22%2C%22ip%22%3A%222001%3Adb8%3A1%3A%3A11%22%2C%22port%22%3A6379%7D%5D%7D%7D slave downstreamaprimarynode000000000000000000 0 0 1 connected
downstreambprimarynode000000000000000000 198.51.100.22:6379@16379,down-b-primary.example,shard-id=downstreamshardb000000000000000000000000 master - 0 0 2 connected 8192-16383
downstreambreplicanode000000000000000000 198.51.100.23:6379@16379,down-b-replica.example,shard-id=downstreamshardb000000000000000000000000 slave downstreambprimarynode000000000000000000 0 0 2 connected
vars currentEpoch 2 lastVoteEpoch 0
```

### DOWNSTREAM A PRIMARY NODE

```text
downstreamaprimarynode000000000000000000 198.51.100.20:6379@16379,down-a-primary.example,shard-id=downstreamsharda000000000000000000000000,ccr=<encoded JSON> myself,master - 0 0 1 connected 0-8191
```

Decoded `ccr` value, for reading only.
In `nodes.conf` this JSON is stored percent-encoded on the node line above.

```json
{
  "upstream": {
    "shard-id": "upstreamsharda00000000000000000000000000",
    "nodes": [
      {
        "node-id": "upstreamaprimarynode00000000000000000000",
        "role": "primary",
        "ip": "2001:db8:1::10",
        "port": 6379
      },
      {
        "node-id": "upstreamareplicanode00000000000000000000",
        "role": "replica",
        "ip": "2001:db8:1::11",
        "port": 6379
      }
    ]
  }
}
```

### DOWNSTREAM A REPLICA NODE

```text
downstreamareplicanode000000000000000000 198.51.100.21:6379@16379,down-a-replica.example,shard-id=downstreamsharda000000000000000000000000,ccr=<encoded JSON> slave downstreamaprimarynode000000000000000000 0 0 1 connected
```

Decoded `ccr` value, for reading only.
In `nodes.conf` this JSON is stored percent-encoded on the node line above.

```json
{
  "upstream": {
    "shard-id": "upstreamsharda00000000000000000000000000",
    "nodes": [
      {
        "node-id": "upstreamaprimarynode00000000000000000000",
        "role": "primary",
        "ip": "2001:db8:1::10",
        "port": 6379
      },
      {
        "node-id": "upstreamareplicanode00000000000000000000",
        "role": "replica",
        "ip": "2001:db8:1::11",
        "port": 6379
      }
    ]
  }
}
```

## Upstream view

This is the view from upstream shard A's primary. Only shard A's primary and replica
include `ccr` data about their downstream primaries.
The planned CCR gossip is shard-local, so shard B rows show only normal cluster metadata.

```text
upstreamaprimarynode00000000000000000000 192.0.2.10:6379@16379,up-a-primary.example,shard-id=upstreamsharda00000000000000000000000000,ccr=%7B%22downstreams%22%3A%5B%7B%22shard-id%22%3A%22downstreamsharda000000000000000000000000%22%2C%22nodes%22%3A%5B%7B%22node-id%22%3A%22downstreamaprimarynode000000000000000000%22%2C%22role%22%3A%22primary%22%2C%22ip%22%3A%222001%3Adb8%3A2%3A%3A20%22%2C%22port%22%3A6379%7D%5D%7D%5D%7D myself,master - 0 0 1 connected 0-8191
upstreamareplicanode00000000000000000000 192.0.2.11:6379@16379,up-a-replica.example,shard-id=upstreamsharda00000000000000000000000000,ccr=%7B%22downstreams%22%3A%5B%7B%22shard-id%22%3A%22downstreamsharda000000000000000000000000%22%2C%22nodes%22%3A%5B%7B%22node-id%22%3A%22downstreamaprimarynode000000000000000000%22%2C%22role%22%3A%22primary%22%2C%22ip%22%3A%222001%3Adb8%3A2%3A%3A20%22%2C%22port%22%3A6379%7D%5D%7D%5D%7D slave upstreamaprimarynode00000000000000000000 0 0 1 connected
upstreambprimarynode00000000000000000000 192.0.2.12:6379@16379,up-b-primary.example,shard-id=upstreamshardb00000000000000000000000000 master - 0 0 2 connected 8192-16383
upstreambreplicanode00000000000000000000 192.0.2.13:6379@16379,up-b-replica.example,shard-id=upstreamshardb00000000000000000000000000 slave upstreambprimarynode00000000000000000000 0 0 2 connected
vars currentEpoch 2 lastVoteEpoch 0
```

### UPSTREAM A PRIMARY NODE

```text
upstreamaprimarynode00000000000000000000 192.0.2.10:6379@16379,up-a-primary.example,shard-id=upstreamsharda00000000000000000000000000,ccr=<encoded JSON> myself,master - 0 0 1 connected 0-8191
```

Decoded `ccr` value, for reading only.
In `nodes.conf` this JSON is stored percent-encoded on the node line above.

```json
{
  "downstreams": [
    {
      "shard-id": "downstreamsharda000000000000000000000000",
      "nodes": [
        {
          "node-id": "downstreamaprimarynode000000000000000000",
          "role": "primary",
          "ip": "2001:db8:2::20",
          "port": 6379
        }
      ]
    }
  ]
}
```

### UPSTREAM A REPLICA NODE

```text
upstreamareplicanode00000000000000000000 192.0.2.11:6379@16379,up-a-replica.example,shard-id=upstreamsharda00000000000000000000000000,ccr=<encoded JSON> slave upstreamaprimarynode00000000000000000000 0 0 1 connected
```

Decoded `ccr` value, for reading only.
In `nodes.conf` this JSON is stored percent-encoded on the node line above.

```json
{
  "downstreams": [
    {
      "shard-id": "downstreamsharda000000000000000000000000",
      "nodes": [
        {
          "node-id": "downstreamaprimarynode000000000000000000",
          "role": "primary",
          "ip": "2001:db8:2::20",
          "port": 6379
        }
      ]
    }
  ]
}
```
