Added:

- **A proto method option names the transports a method is left out of (#2354).** `(qrdb.v1.exclude)` in `qrdb/v1/permission.proto` carries the transport names and the reason. An option with an unknown transport name, no transport or an empty reason is an error when it is read. The option is a declaration only: no transport skips a method because of it yet, and it does not change the permission the method needs.
