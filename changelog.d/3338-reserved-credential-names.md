Added:

- **A hosting program can keep credential names for itself (#3338).**
  `node.WithReservedCredentialPrefixes` names prefixes at build. In the system
  store every credential verb, on every transport and the embedded one, refuses
  a name under one of them with a permission denial, whatever permission the
  caller holds and whether or not the credential exists, and lists leave it
  out. The program stores, reads, rotates and deletes those credentials through
  `Node.ReservedCredentials`, which no transport serves. Tenants' stores are
  not affected.
