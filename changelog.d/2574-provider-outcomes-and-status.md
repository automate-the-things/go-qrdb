Added:

- feat(tenant): a tenant barrier's status shows the last outcome of its key provider (released, refused or unavailable), the custody of the last release and the time of the attempt, on every transport, the SDK and `qrdb tenant barrier-status`; the reason a provider gives is logged, never reported.
- feat(seal): a key provider's strategy must implement `ProtectedSealingStrategy` or it is refused; `sealtest.KeyProvider` is a provider a test can allow, refuse or take down.
