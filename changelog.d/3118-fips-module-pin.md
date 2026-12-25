Changed:

- **The `-fips` release binaries are built on a pinned module (#3118).** Built on the Go Cryptographic Module v1.26.0, NIST certificate 5581, run in its approved mode. `go version -m` on a `-fips` binary shows `GOFIPS140=v1.26.0-cd900eea`, and the release fails when one shows anything else. Earlier releases used the toolchain's newest module. The standard binaries are unchanged and are not FIPS artifacts.
