Fixed:

- **`ListStrict` answers from the factor set record, or fails (#3345).** `sdk.StrictUserAuthFactorLister` listed an auth factor whose enrollment never committed. It now lists a factor only when its record is revoked or the user's factor set names it, and otherwise reads again and fails with `*sdk.FactorMembershipUndecidedError`. A caller that may not reach the user's owning tenant is refused with `*tenant.CrossTenantDeniedError`. A list that is still changing on the last read is classified `Aborted`, and an undecided factor `FailedPrecondition`.
