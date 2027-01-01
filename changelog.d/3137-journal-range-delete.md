Fixed:

- **`file` and `objstore` engines: a replayed batch commit removes every key of its range delete (#3137).** This concerns Go programs that buffer `DeleteRange` in a storage batch. When the commit failed after its journal was published, the replay at the next write or open removed only the range's first key and reported success. The range is now expanded to single-key deletes before the journal is written. The journal format is unchanged, so an earlier version can still replay it.
