Added:

- **Self-registration in an open tenant (#1861).** `auth.registration_mode` (`invite_only`, the default, or `open`) sets the node default and `qrdb tenant registration set|get` a tenant's own; the public, unauthenticated `Register` verb on REST, gRPC, QUIC, MCP and Unix (`transport.Client.Register`, `qrdb register`) creates an account with only the tenant's `user` role in an open tenant, and refuses an invite_only, unknown or inactive tenant with one and the same error. The system tenant is always `invite_only`.
