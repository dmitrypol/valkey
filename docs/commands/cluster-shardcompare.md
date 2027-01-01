`CLUSTER SHARDCOMPARE remote-host remote-port [AUTH remote-user remote-password] [TIMEOUT milliseconds]`
compares the local cluster with the slot layout reported by one remote node.
It never moves slots or changes replication. Either cluster can serve as the reference.

```text
CLUSTER SHARDCOMPARE 2001:db8::20 6379 TIMEOUT 5000
```

The node opens one connection using the local replication transport settings.
It sends `AUTH` only when credentials are supplied, then requests `CLUSTER SHARDS`.
The remote user must have permission to run that command, and the remote version must
report shard IDs. A single positive timeout covers connection setup, authentication
and the full reply. The default is 5000 milliseconds. There are no retries.
Remote failures, invalid slot ranges, overlapping ranges and incomplete coverage
of slots 0 through 16383 return errors without a plan.

The reply is a RESP3 map or an alternating key/value array in RESP2.
It includes `status` and `shard_counts` with `local` and `remote` counts, including
shards with no slots. Replica counts do not affect the comparison.

* `SHARD_COUNT_MISMATCH` returns only those two fields.
* `MATCH` includes `shard_pairs`, a zero `mismatched_slot_count` and an empty
  `recommended_slot_migrations` array.
* `SLOT_MISMATCH` includes the pairs, the number of slots to move and the recommended
  migrations. Each migration gives inclusive `start_slot` and `end_slot` bounds,
  `source_local_shard_id` and `target_local_shard_id`. Ranges are sorted by source,
  target and numeric start slot.

Each pair contains `local_shard_id`, `remote_shard_id` and a `remote_primary_endpoint` map, including pairs with no slots.
The map contains the primary's advertised `ip` string and an integer `port` selected for the TCP or TLS comparison connection.
After `MATCH`, the control plane passes `ip` and `port` from `remote_primary_endpoint` to `CLUSTER SHARDREPLICATE` on the paired local primary.
`CLUSTER SHARDREPLICATE` verifies that the endpoint is the primary of the paired remote shard before attaching.

Identical slot sets pair first.
Remaining pairs are chosen by greatest shared slot count, breaking ties by local ID and then remote ID.
Pairs are returned in local ID order.
Check that nodes agree on the layout before acting on a recommendation.
