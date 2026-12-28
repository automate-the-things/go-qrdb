Fixed:

- **An index create sees the writes applied just before it (#1821).** On the
  Pebble store, a create without key order that was applied together with a
  delete could keep an entry for the deleted record, and one applied together
  with a put could miss the new record or a duplicate value. Every index
  create now reads the records as those writes leave them, so the index is the
  same however the commands are grouped.
