Changed:

- **One function clears and refills an index's entries (#1821).** On the
  Pebble store, every index create and drop goes through it. The form of the
  command decides which records a create reads: with key order, the records as
  the commands applied just before it leave them; without, the records
  committed before them.
