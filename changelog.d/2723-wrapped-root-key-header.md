Changed:

- **The wrapped root key of a Shamir barrier names its algorithm (#2723).** The
  record moves to version 3: it carries an algorithm header, and the header is
  part of what the wrap authenticates. A version 2 record is refused and
  nothing is migrated, so a node whose Shamir barrier was keyed by an earlier
  release cannot be unsealed by this one and has to be initialized again.
- **Recovery keys from an earlier release have to be replaced (#2723).** They
  are stored in the same record, so a barrier that a passphrase or a
  system-managed key opens can hold them in version 2. It still opens that way,
  but their quorum no longer recovers it, and a recovery keyring exported with
  them is refused on import. Replace them while the barrier opens. For the
  system barrier, run `qrdb barrier recovery delete` first, because
  `qrdb barrier recovery generate --threshold M` is refused while the old keys
  are there; then run `generate`, and let each holder claim the new share with
  `qrdb barrier officer claim --domain recovery`. For another barrier, call
  `DeleteRecoveryKeys` and then `GenerateRecoveryKeys`. Then export the keyring
  again with `ExportRecoveryKeyring`.
