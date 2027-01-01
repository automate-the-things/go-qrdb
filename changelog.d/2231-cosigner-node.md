Added:

- **A node cosigns the checkpoints of other logs (#2231).**
  `qrdb vlog watch create`, `list` and `delete` (`VlogWatchCreate`,
  `VlogWatchList` and `VlogWatchDelete` on every transport) manage the logs a
  tenant watches, under the new permission `vlog:watch_manage` that Admin holds.
  The node makes its own ML-DSA-44 or Ed25519 keys for each. `VlogCosign`
  cosigns a checkpoint only when a key of the log signed it and it extends the
  last one the node cosigned. `POST /vlog/add-checkpoint` serves the same over
  the C2SP witness protocol, for an authenticated caller that holds
  `vlog:cosign`.
