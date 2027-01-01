Changed:

- **Idle tenants no longer cost a standalone node memory and open files (#1729).**
  The tenants' home stores share one block cache of `storage.cache_size` and
  one budget of `storage.max_open_files`, where each had its own. At most
  `storage.max_open_homes` homes are open (new; `0` is 128): one that no
  request, lease or watch uses is closed after five minutes, or sooner when
  another tenant needs its place, and opens again on its next use. When every
  open home is in use, a request to another tenant fails as unavailable until
  one is free. Memory nodes are not affected.
