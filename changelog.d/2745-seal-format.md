Added:

- **The sealed form of a tenant's object (#2745).** A stream of any length is sealed in 64 KiB segments under a content key of its own and read back, whole or by byte range, with one segment in memory. A stream that was cut, reordered or altered, or that belongs to another tenant, is refused. Nothing on the server or in the SDK uses it yet.
