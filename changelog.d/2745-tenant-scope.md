Added:

- **The tenant scope of an object (#2745).** An internal package gives every
  tenant a key prefix on an object backend that never starts another
  tenant's, refuses an object key with a `.` or `..` segment, and refuses a
  call for an unknown, deleted, sealed or unreachable tenant before a backend
  is touched. Nothing uses the package yet.
