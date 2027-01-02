Removed:

- **The setting `tls.min_version` is gone (#2856).** Nothing selects a TLS
  version any more, and the value `TLS1.2` goes with the key. A configuration
  file that still has `tls.min_version` is refused at start as an unknown
  field; delete the line. `DaemonTLSConfig` in `sdk/go` loses the field
  `MinVersion` and the method `CryptoTLSMinVersion`.
