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
