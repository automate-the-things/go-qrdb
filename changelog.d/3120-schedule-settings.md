Added:

- **The settings of a backup schedule are read and checked at start (#3120).**
  `backup.schedules` lists captures by name, interval, time of day, shards, key
  provider, retention and restore-test interval, and `backup.restore_test`
  bounds the restore test. A wrong value stops the start with an error that
  names the key. A schedule requires `backup.destination`. The scheduler is not
  built yet: nothing runs from these keys.
