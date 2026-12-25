Fixed:

- **A tenant's `enrollment.ek_required` is changed and audited as one step (#2165).** The change commits only over the record it was decided on, so two administrators changing it at once each audit the value they replaced. It is refused when the audit trail cannot record it. A stored record without `ek_required` is an error and no longer reads as an opt-out.
- **The platform operator cannot change a strict tenant's enrollment setting (#2165).** `tenants:set_enrollment:cross` reaches another tenant only when that tenant's effective isolation policy is `operator-access`, as reads of its users and roles do.
