Added:

- **The embedded transport reads an index one page at a time (#2570).**
  `Transport.IndexPage` of `sdk/go/transport/embedded` takes an
  `index.IndexPageRequest` and returns an `*index.Page`, under the permission
  `index:scan`. A limit out of range, a position of another index, an index
  that cannot be paged and a missing index are each refused with a typed error.
  `Request` for `IndexPage` refuses a destination that cannot hold the page.
  `transport.IndexClient` does not have the method yet, and no other transport
  serves it.
