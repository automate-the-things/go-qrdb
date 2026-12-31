Removed:

- **A Security Officer PIN record without its costs is no longer read (#2723).** The first form of the stored SO PIN hash, which named its KDF and not its costs, is refused: `VerifySOPIN` and `CommitSOPINRecord` answer `ErrSOPINInvalid`. Nothing is migrated, so an SO PIN stored in that form no longer verifies.
- **`pkg/seal/kdf` no longer assumes a cost (#2723).** `Verify` refuses a hash that records no costs with `ErrInvalidHashFormat`, and one that leaves out a single cost with `ErrParamsOutOfRange`. Before, it derived with the defaults of the running binary.
