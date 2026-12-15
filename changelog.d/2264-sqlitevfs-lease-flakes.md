Fixed:

- SQLite VFS reads pages it has not read yet in batches (#2264). Over a remote transport (`qrdb sqlite`, the SDK's service backend), a connection fetches such pages in ranged batches of 256 KiB instead of one request per page. A full scan such as `PRAGMA integrity_check` on a database of a few MiB now makes tens of round trips, not thousands.
