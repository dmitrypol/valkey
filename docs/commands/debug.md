The `DEBUG` command is an internal command.
It is meant to be used for developing and testing Valkey.

## Simulate cross-cluster replication

On a cluster-enabled test node with local debug commands enabled, use `DEBUG CCR-INFO SET <scenario>` to select the reporting state for that node.
Both `CLUSTER INFO` and `CLUSTER INFO CCR` use the simulated state and the real local shard ID.
The override affects all clients of that node until cleared or restarted.
It leaves cluster membership, write permissions, and replication connections unchanged.

| Scenario | What the node reports |
| --- | --- |
| `upstream-two-downstreams` | Two connected downstream primaries |
| `upstream-one-downstream` | The same upstream with one downstream still connected |
| `downstream-streaming` | A live upstream link with cached upstream nodes |
| `downstream-disconnected` | A lost link with the attachment, cached nodes, and last offsets retained |
| `downstream-syncing` | An initial snapshot transfer with no previous stream history |
| `downstream-unattached` | A downstream with no upstream attachment |

Use a primary to inspect live fields.
A local replica reports only the common fields and any cached upstream topology.

```text
DEBUG CCR-INFO SET downstream-streaming
CLUSTER INFO CCR
DEBUG CCR-INFO SET downstream-disconnected
CLUSTER INFO CCR
DEBUG CCR-INFO CLEAR
```

`DEBUG CCR-INFO CLEAR` restores reporting from local runtime state.
