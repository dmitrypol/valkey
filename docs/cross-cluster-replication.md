# Replicating a Valkey cluster

Cross-cluster replication copies each source shard into the destination shard
that owns the same slots. The destination node remains a primary in its own
cluster, serves reads, and forwards updates to its local replicas. The clusters
can have different numbers of replicas, including zero.

1. On the destination, run `CLUSTER SLOTTOPOLOGY <source-ip> <source-port>`.
   The reply identifies the destination as `cluster1` and the source as
   `cluster2`. When the shard counts differ, it returns
   `SHARD_COUNT_MISMATCH` and a null slot count. With equal counts, it reports
   the number of mismatched slots and their inclusive ranges. Each cluster
   numbers its shards by the first stable slot they own, starting at `shard-1`.
   Use `CLUSTER SHARDS` on each cluster to map those slots to actual endpoints.
   Complete any slot moves and repeat the comparison until it returns `ALIGNED`.
2. Run `CLUSTER SETWRITEMODE READONLY` on any destination node. The change
   propagates asynchronously. Check `cluster_write_mode` and
   `cluster_write_mode_version` in `CLUSTER INFO` on each destination node
   before proceeding. The mode and its version survive a restart.
3. On **each destination primary**, run
   `CLUSTER SHARDREPLICATE <source-ip> <source-port>` with the corresponding
   source primary. Both clusters must have stable ownership, compatible
   database counts, and matching native module type encodings. The command
   rechecks the topology during the handshake. An `OK` means the source
   accepted the full synchronization request. **The snapshot replaces the
   destination shard's existing data.** Subsequent writes and deletes follow
   the snapshot in replication order.
4. Check `shard_source_link_status` in `INFO REPLICATION` on each destination
   primary. It becomes `up` after the snapshot loads. A disconnected shard
   retries the source and requests a fresh snapshot. After a destination
   process restart or a change of primary, reissue the attachment on the
   current destination primary.

Both endpoint commands accept just a port for a source at `127.0.0.1`. For an
authenticated topology check, append `AUTH <password>` or
`AUTH2 <username> <password>` using a source account allowed to run
`REPLCONF`. Shard replication uses the destination's normal replication
credentials and TLS settings.

To make the destination independent, run `CLUSTER SHARDREPLICATE NO ONE` on
each destination primary, then `CLUSTER SETWRITEMODE READWRITE`. Detaching
preserves the copied data and local replicas. Source-side `WAIT` counts
acknowledgments from local replicas only.
