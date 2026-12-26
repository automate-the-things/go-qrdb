Fixed:

- **A state machine that cannot read one index page says so by type (#2570).**
  `PebbleStateMachine` answered an `index.IndexPageRequest` with
  `InvalidQueryError`, and the kv, regular and fast state machines did not
  recognise it. Each now returns `*index.PageUnsupportedError` naming the
  index; a missing index on `PebbleStateMachine` is `*index.NotFoundError`,
  and a state machine with no index manager returns
  `ServiceNotConfiguredError`, as its scan does. None answers from a full scan.
