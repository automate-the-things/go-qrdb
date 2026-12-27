Added:

- **A deleted service principal's identifier is never used again (#3011).** A delete leaves a marker with the identifier, tenant, name and time, so a read by identifier still answers the name, in state `deleted`, to the owning tenant on every transport. A new service principal of the same name gets another identifier and matches no policy that names the old one. On a cluster a delete is refused until every member runs a release with this change.
