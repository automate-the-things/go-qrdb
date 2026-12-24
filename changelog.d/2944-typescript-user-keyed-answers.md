Fixed:

- **The TypeScript SDK returns user-named keys unchanged over REST (#2944).** `index.scan` returns each indexed value, `kv.scan` each key and `sql.query` each row's column names exactly as the server sent them. They were converted from snake_case to camelCase, so `a_b` came back as `aB`, and an answer holding both kept only one of them.
