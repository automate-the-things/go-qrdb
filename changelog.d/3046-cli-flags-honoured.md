Fixed:

- **`qrdb ts write` and `ts query` keep every `--tag` (#3046).** A tag without
  `=` or with an empty key is refused; it was dropped, so a point went to the
  wrong series and a query matched too much. Each flag is one tag and a comma
  belongs to its value: write `--tag a=1 --tag b=2`, not `--tag a=1,b=2`.
