Fixed:

- **A canceled online restore no longer leaves the shard stopped (#1777).** The
  shard is started again even when the request is canceled or runs out of time
  while the snapshot is being imported.
