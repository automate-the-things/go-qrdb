Changed:

- **The built-in Operator holds four more time series calls (#1877).** `timeseries:write_point`, `timeseries:rich_query`, `timeseries:get_retention` and `timeseries:list_metrics` are added to the Operator's grants (`registerOperatorGrants`) in every tenant on reconcile (`qrdb roles reconcile-all`), so the `tenant-agent` role, which holds only what the tenant's Admin, Operator or Auditor holds, can hold them (owner ruling 1888, QR-10b).
