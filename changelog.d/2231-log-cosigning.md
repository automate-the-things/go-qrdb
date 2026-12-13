Added:

- **Verifiable-log checkpoints carry C2SP cosignatures in the `pkg/vlog` library (#2231).** A log's descriptor can configure a set of Ed25519 cosigners and a threshold; `Descriptor.Cosigned` reports which of them cosigned a checkpoint and whether the threshold is reached, and a `Cosigner` cosigns only a checkpoint the log signed that extends the last one it cosigned, as c2sp.org/tlog-cosignature specifies. No transport or command exposes them yet.
