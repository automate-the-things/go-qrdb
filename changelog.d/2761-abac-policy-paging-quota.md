Added:

- **A tenant quota for stored ABAC policies (#2761).** `max_abac_policies` caps the ABAC policies a tenant stores: `-1` is unlimited and `0` the system default, `tenant.default_quotas.max_abac_policies` in the server config. `qrdb tenant update-quotas --max-abac-policies` and the tenant quota calls of every transport and both SDKs set and report it. A create beyond it fails with the typed quota error (429 / `RESOURCE_EXHAUSTED`) and writes nothing, and a delete frees the place. A create is also refused for a tenant that is not registered.
