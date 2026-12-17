Added:

- **One admission decision for every transport (#2357).**
  `AuthMiddleware.Admit` takes a `Call` (the full gRPC method name, the
  transport, the permission, a public flag and the caller's source address)
  and holds the order of refusals in one place: a public call is throttled by
  its source host; otherwise no identity is unauthenticated, a method with no
  permission is denied (`NoPermissionError`), then the rate limit, the
  authorization decision and the attested-caller gate run as before. An audit
  record written for a call admitted through `Admit` also names the method and
  the transport. No transport calls `Admit` yet.
