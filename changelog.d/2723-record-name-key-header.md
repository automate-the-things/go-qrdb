Changed:

- **An encrypted `file` store records the algorithm of its record names (#2723).** The record-name key file starts with an algorithm header that names the MAC, HMAC-SHA-256, and the header is part of what the MAC covers. A key file without a header is refused. The store format is version 5: a `file` data directory written by an earlier version is refused at open with `FormatVersionMismatchError`, and there is no migration.
