Fixed:

- **A page of an index is refused correctly in more cases (#2570).** A page
  position of a database with a Raft shard of its own is refused by every other
  database; a position such a database handed out before this change is refused
  too, so start that walk again. A malformed bound of a numeric index names the
  index as the caller does. A state machine that serves no index pages reports
  a missing index as missing, and names the recorded encoding of a text index
  in the older one.
