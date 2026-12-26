Added:

- **CI proves the build comparison catches a clock stamp (#2783).** `make test-repro-put-back` builds `qrdbd` twice with the build date put back to the clock and passes only when `repro-compare` fails naming the binary; the same two builds stamped with the commit's time must pass. `reproducible-compare` runs it. Each binary must also print the date it was built with.
- **A release build without a commit time is refused (#2783).** When git cannot read the commit's time and `SOURCE_DATE_EPOCH` is unset, the release builds and `make release-smoke` fail instead of stamping `unknown`. A `SOURCE_DATE_EPOCH` that is empty or not digits is refused by every target before Make or a shell expands it.
