Returns the receiving node's shard ID, slot ranges, and members. The reply
has the same format as one entry in `CLUSTER SHARDS`. A shard that has no
assigned slots returns an empty slots array.
