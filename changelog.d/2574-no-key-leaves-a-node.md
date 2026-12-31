Changed:

- **No barrier key leaves a node** (#2574). Every serving node makes its own
  barrier key from the barrier owner's signed init statement, for every
  strategy, so no message between nodes carries a sealed or plain barrier
  key. Each replica a create, scale or rebalance places keys itself, and
  every node's key fingerprint differs. A build gate
  (`TestNoKeyLeavesANode_RemovedNamesAreGone`) fails if the removed key
  shipping names come back: `DistributeTenantKey`, `ExportSealedBlob`,
  `ImportSealedBlob`, `KeyDistributor`, `WithKeyDistributor`,
  `RebalanceKeyDeliverer` and `ownKeyOnEveryNode`, and the removed routes and
  options below.
- `lifecycle.RaftTenantClusterConfig` loses its `Barriers`, `TrustDomain`,
  `Decrypter`, `Revocation` and `Clock` fields; `Identity` now only signs the
  platform's init statement.
- `lifecycle.ComposeRaftTenantCluster` returns nothing. The
  `lifecycle.RaftTenantCluster` type and its `ServerOptions` method are gone,
  since the composition adds no server route.

Removed:

- The REST routes `POST /v1/cluster/keydelivery` and
  `GET /v1/cluster/nodekey`, with the `clusterkeys` receiver and sender.
- The options `rest.WithClusterKeyReceiver`, `server.WithClusterKeyReceiver`
  and `node.WithKeyDeliveryDecrypter`.
- The key-delivery ALPN identifier `qrdb-keydelivery/1` and the
  `X-Qrdb-Keydelivery-Wire` request header.
