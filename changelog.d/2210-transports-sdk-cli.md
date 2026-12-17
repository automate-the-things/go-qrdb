### Added

- A tenant's signed placement policy can be submitted with its create, which refuses an invalid policy before anything is created, and the qrdb v1 API gains `SetTenantPlacementPolicy` and `GetTenantPlacementPolicy`. Refused policies come back as typed refusals: wrong signer or malformed, epoch conflict, too few nodes, and tenant mismatch.
