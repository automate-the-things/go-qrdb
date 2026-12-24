Changed:

- **A platform backup no longer covers a strict tenant's groups (#2730).** `backup:create` and `backup:restore` of a shard owned by a tenant under strict isolation are refused with 403, and a backup that names no shards leaves those shards out. A shard whose owner or isolation policy cannot be read is refused too.
