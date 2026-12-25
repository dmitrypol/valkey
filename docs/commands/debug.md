The `DEBUG` command is an internal command.
It is meant to be used for developing and testing Valkey.

### Single-slot CCR handoff prototype

Run `./runtest --single unit/cluster/ccr-slot-migration` in a development checkout.
The test relays two upstream replication streams and carries the handoff messages
between downstream primaries. Use these debug commands only on disposable test
clusters. **Granting the slot deletes its keys on the downstream source.**

1. On the target, `DEBUG SLOTMIGRATION CCR-IMPORT <name>` marks an established
   import before the first stream ACK. The upstream grant and successful
   `FINISH` leave the imported keys hidden. A failed import rolls back.
2. On the target, `DEBUG SLOTMIGRATION CCR-REQUEST <name>` returns the migration
   name, slot, source ID, target ID and source configuration epoch.
3. On the source, `DEBUG SLOTMIGRATION CCR-GRANT <name> <slot> <source> <target> <source-epoch>`
   returns `GRANTED` followed by the request fields. An identical retry returns
   `REPLAY` and the same fields while the grant is pending.
4. On the target, `DEBUG SLOTMIGRATION CCR-CLAIM <name> <slot> <source> <target> <source-epoch>`
   accepts the matching fields and schedules the local takeover.

The prototype trusts the test relay to deliver a claim only after a grant.
It supports one outstanding grant per source and keeps that record in memory.
