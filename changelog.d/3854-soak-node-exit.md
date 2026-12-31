Fixed:

- **A cluster-proof soak reports a node that exits by itself (#3854).** With
  the new optional `state` command in the targets file, `make cluster-proof`
  watches every node's container. When one is not running and no fault stopped
  it, the run ends at once with a reason that names the node, and `run.json`
  and `verdict.json` hold the container's exit code, its out-of-memory flag
  and its end time, so a kill for lack of memory can be told from an exit of
  the server. A fault that can stop a node is injected only after a read that
  says the node runs, and the reads before a fault are recorded apart from it.
  A failed read is recorded without the command's output, and the new template
  function `stateFormat` limits that output to the fields the soak reads.
  `make cluster-proof-exit` proves both kinds of exit against real containers,
  and `make cluster-proof-ci` runs it first.
