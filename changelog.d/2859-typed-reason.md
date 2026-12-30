Added:

- **A hold's reason is a code its source registered (#2859).** An embedder registers each source with the reasons it may give, at least one; a hold placed for any other reason is refused with a typed error, before anything is audited or stored. A source may add a reference of its own, up to 1024 bytes of text, which is stored and audited but not interpreted. The record and the audit records of a hold also name the tenant of whoever asked. A stored hold without a well-formed reason is reported as an error, not as no hold. Nothing in the server places a hold yet.
