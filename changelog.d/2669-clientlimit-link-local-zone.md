Fixed:

- **A link-local client keeps its interface in the client rate-limit key
  (#2669).** `transport.client_rate_limit` keyed `fe80::1%eth0` and
  `fe80::1%eth1` as one client, so one host's traffic could spend another's
  budget. A scoped address is now keyed by its `/64` on the link it arrived
  on (`fe80::%2/64`): a zone written by name or by index is one bucket, and
  two interfaces are two.
