Fixed:

- **Adding a replica spends far less of its time in admission (#3841).** Before an add, the feature gate read the records of every activated feature one after another, about 180 reads of the system shard, inside the request's five seconds. Admission now makes a handful of reads, however many features are activated; a feature whose activation is still under way costs one more. An add on a busy cluster can still fail with `503` and `read committed membership of shard ...: timeout`; send it again.
