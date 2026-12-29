Changed:

- **Encrypted files and objects name their algorithm (#2723).** The header of
  an encrypted file or object-store object now names the AEAD its data is
  sealed under, and an open uses that one and no other. The name is
  authenticated with every block and with the file's key. Files and objects
  written by an earlier version name no algorithm and are refused: a server
  that runs with the seal on does not read a data directory or an object store
  of an earlier version. Nothing is migrated.
