Fixed:

- **Adding a replica no longer runs out of time in admission (#3841).** Before an add, the feature gate read the records of every activated feature one after another, about 180 reads of the system shard. On a busy cluster they used up the request's five seconds, and the add failed with `503` and `read committed membership of shard ...: timeout`, although that shard was healthy. Admission now makes a handful of reads, however many features are activated; a feature whose activation is still under way costs one more.
