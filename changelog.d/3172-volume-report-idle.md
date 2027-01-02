Fixed:

- **A node without volume pools no longer writes to an idle store (#3172).** It
  wrote its empty volume report every 5 seconds, so the store's revision moved
  with no client activity. It now writes that report once at start, replacing
  any it left before a restart, and again only when its pools change. A node
  that names pools reports every 5 seconds as before.
- **An embedded node keeps reporting its volume pools after its boot context
  ends (#3172).** The Go SDK's node tied the report to the context passed at
  boot, so cancelling that context after a successful boot let the report
  expire and the node's pools read as `no report`.
