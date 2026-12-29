Changed:

- **Every start reads the data directory's feature ledger first (#2781).**
  `qrdbd --mode standalone`, the Go SDK's standalone server and the embedded
  server binding now refuse a data directory whose ledger names a feature the
  binary lacks, with `UnsupportedFeatureError` naming it, before anything is
  written under the directory. A ledger that cannot be read refuses the start
  too.
