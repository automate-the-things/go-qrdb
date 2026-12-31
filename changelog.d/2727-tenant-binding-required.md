Security:

- **A tenant's certificate login always needs an enrolled key (#2727).** The
  certificate binding policy is `required` for every tenant but the system
  tenant, strict or not. `auth.mtls_binding_policy: enrolled` now relaxes the
  system tenant only. On a node set to `enrolled`, a certificate login of a
  tenant's account that has no enrolled certificate, or of a certificate that
  names no account, is refused with 401: enrol each account's certificate
  (`users:add_cert_binding`) before upgrading.
