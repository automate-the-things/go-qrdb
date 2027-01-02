Fixed:

- **`qrdb ts write` and `ts query` keep every `--tag` (#3046).** A tag without
  `=` or with an empty key is refused; it was dropped, so a point went to the
  wrong series and a query matched too much. Each flag is one tag and a comma
  belongs to its value: write `--tag a=1 --tag b=2`, not `--tag a=1,b=2`.
- **`qrdb database update-barrier` needs `--enabled` or `--disabled` (#3046).**
  A call with neither was sent as a request to disable the encryption
  barrier; it is refused.
- **`qrdb database update-etcd` needs `--enabled` or `--disabled` (#3046).** A
  call with neither switched the etcd listener off, even one that only named an
  address; it is refused.
- **A share claim no longer loses the envelope to a bad `--out` (#3046).** The
  `claim` and `claim-complete` commands of the system, tenant and database
  barriers create `--out` before the claim is sent and refuse a path that
  cannot be written. If the write fails later, or the path names another file
  once the envelope is written, they print the envelope. An
  existing file, which was overwritten, is now refused: after a rekey, claim to
  a new path. A failed claim leaves the empty file it created, and the error
  names it: remove it, or name another path, before the next claim. If the path
  names another file by then, the error says so and that file is left alone.
