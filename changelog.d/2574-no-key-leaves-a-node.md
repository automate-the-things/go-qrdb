Changed:

- **No barrier key leaves a node** (#2574). Every serving node makes its own
  barrier key from the barrier owner's signed init statement, for every
  strategy, so no message between nodes carries a sealed or plain barrier
  key. A build gate (`TestNoKeyLeavesANode_RemovedNamesAreGone`) fails if the
  removed key shipping names come back: `DistributeTenantKey`,
  `ExportSealedBlob`, `ImportSealedBlob`, `KeyDistributor`,
  `WithKeyDistributor`, `RebalanceKeyDeliverer` and `ownKeyOnEveryNode`.
