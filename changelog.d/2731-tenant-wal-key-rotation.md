Added:

- **Retire a tenant's old key epochs (#2731).** `seal.StorageBarrier` has `RetireUnreferencedEpochs`, which destroys the data keys of old epochs that nothing still needs. Every place that can hold ciphertext reports the epochs it uses through a `seal.EpochSource`, and an error from any of them keeps every key. The server has the scan that builds those sources for a tenant, and does not run it yet: old epochs are still kept until a later change connects it.
