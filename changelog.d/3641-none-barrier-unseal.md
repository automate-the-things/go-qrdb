Fixed:

- **A sealed tenant barrier with the strategy `none` opens without a key (#3641).** `TenantService.TenantBarrierUnseal` refused an empty key with `ErrEmptyPassphrase` before it looked at the barrier's strategy, so a caller that had no key to give could not open such a barrier again. The strategy recorded for the barrier now decides: `none` opens without a key, and every other strategy, or one that cannot be read, still refuses an empty key.
