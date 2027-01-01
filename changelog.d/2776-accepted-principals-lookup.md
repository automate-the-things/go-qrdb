Changed:

- refactor(auth): the mTLS authenticator asks a lookup (`auth.DelegatedPrincipals`, set with `auth.WithDelegatedPrincipals`) which service principals it accepts tenant-issued delegations for, at every verification, and refuses the delegation when the lookup fails. `auth.WithDelegatedPrincipal` is a lookup of one name, so a node accepts exactly what it accepted before (#2776).
