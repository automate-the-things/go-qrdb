Fixed:

- **Adding a replica spends far less of its time in admission (#3841).** Before an add, the feature gate read the records of every activated feature one after another, about 180 reads of the system shard, inside the request's five seconds. Admission now makes a handful of reads, however many features are activated; a feature whose activation is still under way costs one more. An add on a busy cluster can still fail with `503` and `read committed membership of shard ...: timeout`; send it again.
- **A member add no longer outlasts its own deadline in admission (#3841).** Every read of the admission, also those that run together, ends with the request, so an add whose five seconds are over is refused at once and proposes nothing; before, each blocked read could hold it for up to ten seconds.
- **Adding a node that was not told of an activated feature answers `409`, not `500` (#3841).** gRPC and QUIC answer `FAILED_PRECONDITION`. Enrol the node again, then repeat the add.
