Added:

- **`ConfigProcessor.Process` reports an outcome for every secret reference (#2559).** `ProcessResult.Outcomes` holds one `ReferenceOutcome` per field that held a reference: its path, its `ReferenceState` (`ReferenceResolved`, `ReferenceFailed` or `ReferenceSkipped`) and, when it failed, that field's own error. No outcome carries a value or a resolved secret. `Resolved`, `Unresolved`, `ProtectedUnresolved`, `PlaintextSkipped` and `Errors` keep their meaning, and `sdk/go/secret` re-exports `ReferenceOutcome`, `ReferenceState` and the three states.
