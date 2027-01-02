Fixed:

- **A sealed node refuses every read of its encrypted stores (#923).** A read, scan or snapshot of a sealed file or Pebble store now fails with the sealed error: it no longer reports a key as absent, returns an empty list, or answers from data held in memory, vector search included. While the barrier is sealed the encrypted file system refuses to create, open, rename, remove, link or list files, so a sealed store's files stay as they were.
