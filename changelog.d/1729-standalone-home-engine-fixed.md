Fixed:

- **A volume tenant keeps its data root after an encryption migration (#1729).** The migration's commit replaced the tenant's barrier without carrying the tenant's data root to the replacement. `BarrierRegistry.VolumeTenantDataRoot` then reported no root for the tenant, so reopening it after a pool move refused with `VolumeTenantRootMismatchError` (an empty registered root), and its standalone home would have opened in an empty fallback directory.
