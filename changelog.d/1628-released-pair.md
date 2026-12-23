Added:

- **A released older binary is tested against this tree's data directory (#1628).** `TestUpgrade_PendingUserTTLActivatedRefusesV0585_CLI` starts the released v0.58.5-alpha `qrdbd` on a member's data directory after this tree activated `pending-user-ttl`: with the seal subsystem off it refuses with the typed unsupported-feature error. With the seal subsystem on (the default) that release cannot read this tree's encrypted Pebble logs and exits with an untyped error instead; the rolling-upgrades document says so.
