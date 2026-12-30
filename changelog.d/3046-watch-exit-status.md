Fixed:

- **`qrdb watch` exits non-zero when the server ends the watch (#3046).** A watch the server canceled after the stream opened, for example because its start revision was compacted, printed `watch canceled: <reason>` on stdout and exited 0, so a script read the failed watch as a success. The command now prints the error on stderr and exits non-zero, as it already did for a watch refused at open. Reaching `--timeout` or pressing Ctrl-C still exits 0.
