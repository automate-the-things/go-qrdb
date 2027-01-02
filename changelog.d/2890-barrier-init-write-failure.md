Fixed:

- **A failed store write no longer breaks barrier initialization (#2890).** When the store refused the root key or the barrier metadata, `Initialize` returned an error but left the barrier either unsealed or refusing every retry with "barrier already initialized" until a restart. The barrier is now sealed whenever `Initialize` returns an error, and running a single-admin init again with the same secret completes it, also when the store kept the root key but reported an error.
