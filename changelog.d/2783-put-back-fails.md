Added:

- **CI proves the build comparison catches a clock stamp (#2783).** `make test-repro-put-back` builds `qrdbd` twice with the build date put back to the clock and passes only when `repro-compare` fails naming the binary; the same two builds stamped with the commit's time must pass. `reproducible-compare` runs it.
