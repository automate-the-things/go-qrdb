Added:

- **The Pebble state machine applies the indexed write form (#3421).** A put, put-if-absent, delete or compare-and-swap wrapped in `protocol.OpIndexedWrite` now moves the key's secondary-index entries in the same batch as the record and its lease binding. A value a unique index already holds for another key is refused as a conflict and nothing is written, a new value that is not a JSON object releases the entries of the value it replaces, and a strict unique index keeps its strict mark. No service sends the form yet, so existing writes behave as before.
