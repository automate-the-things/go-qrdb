Fixed:

- A REST route derived from a capability module's gRPC registration can no longer take a built-in path's authentication exemption or authorization (#2477): server construction fails with `*ModuleHTTPRuleError` when a derived route can match a pre-authentication path, a sealed-window or awaiting-admin-credential allowlist entry, or the path of any built-in route (enabled or not), on any method.
