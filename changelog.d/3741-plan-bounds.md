Added:

- **`tenant.plan_bounds` says what a tenant may ask for in a plan of its own
  (#3741).** The bounds hold the highest quota and the entitlements per
  dimension name, for go-qrdb and the layers above it, and say whether a custom
  plan is free. A dimension they leave out is bounded by the deployment's
  default. `quota.ResolveChoice` answers what a chosen plan grants, whether it
  is free and which dimensions are above the bounds; without bounds every custom
  plan needs an administrator's approval. `qrdbd` checks the bounds when it
  loads its configuration file and stops with every error in them. No command or
  API call takes a custom plan yet.
