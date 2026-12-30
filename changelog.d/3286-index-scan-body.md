Changed:

- **The REST index scan takes its bounds in the request body (#3286).** `POST /index/scan` with `index_name` and the optional `start` and `end` in a JSON body replaces `GET /index/scan`, which is removed and answers 405, so an indexed value no longer stands in a URL. An absent bound is open and an empty one is explicit, as before; the permission stays `index:scan` and the response is unchanged. The Go and TypeScript REST clients send the new form; the Go client refuses a bound that is not valid UTF-8, which JSON cannot carry, with `transport.CapabilityUnsupportedError`.
