Fixed:

- **Adding a replica no longer runs out of time in admission on a node that does not lead the system shard (#3841).** Admission made about eight reads of the system shard one after another, each a round to that shard's leader, inside the request's five seconds. When the leader was slow, the add failed with `503` and `read committed membership of shard ...: timeout`. Admission now makes the reads that do not depend on each other together and needs four rounds, or five while a feature's activation is under way. What it refuses is unchanged.
