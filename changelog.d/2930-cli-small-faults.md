Fixed:

- **Small command-line faults (#2930).** `qrdbd status` and `qrdbd peers` refuse `--tls-cert-file` without `--tls-key-file`, or the reverse, naming the missing flag; the query used to go out with no client certificate. `qrdbd` prints a command's error once, not twice. `qrdb version` falls back to the Go build info when the binary carries no version stamp, as `qrdbd version` does. An admin service that cannot add an observer is refused with a message that says so, not one about join requests only.
