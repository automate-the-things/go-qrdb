Changed:

- **Disabling or deleting a service principal stops it at once on every member (#3011).** Its next login and its next call on a connection already open are refused on every transport, its watches and streams end, and every delegation it holds or made is void. A member that cannot read the record refuses the call. A delegation of a service with a record now names that record (`DelegationGrant.Holders` and `.Maker` in `sdk/go`); a cluster issues one once every member can read it.
