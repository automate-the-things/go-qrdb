Changed:

- **SPEC rows say what is on main (#2566, #2586, #2600).** `credentials` names the `credential-sealed-values` activation: values written before it keep the plaintext format until rewritten, and soft delete, undelete, version destroy and metadata changes return `LifecycleInactiveError` until it activates and need the `barrier` strategy. `credential-store-backends` is in progress and records what PR #2246 landed and that the custody class on every transport read remains. `file-backend-encryption` encrypts at rest when a sealing strategy is configured.
