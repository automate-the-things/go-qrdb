Fixed:

- **A REST index request with malformed text is refused (#3864).** `POST
  /index/scan` read invalid UTF-8 or an unpaired surrogate escape in `start` or
  `end` as U+FFFD and returned the matches of another range. It now answers 400
  before the index is read, and `POST /index/create` and `POST /index/drop` do
  the same for their names and `key_prefix`. All three also refuse input after
  the JSON value. A U+FFFD the caller sends is still accepted.
