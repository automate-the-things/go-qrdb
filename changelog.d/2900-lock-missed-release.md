Fixed:

- **A blocking lock no longer misses a release that lands before its watch
  opens (#2900).** `Lock` retries the acquisition once its watch on the lock
  key is open. Before, a lock released or expired between the first attempt
  and the watch left the waiter blocked until another caller took and released
  the lock, or until its context ended.
