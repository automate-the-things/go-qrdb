Changed:

- **The unseal key check value, the root token and the multicast discovery frame name their algorithm (#2723).** Each starts with an algorithm header that its derivation or MAC covers, and each is checked with the algorithm the header names. `seal.UnsealKeyCheckSize` is 54 bytes, and a root token is longer. Nothing is migrated: a check value without a header is refused, so finish the first unseal of every node of a Shamir barrier before upgrading.
- **A cluster claims a Shamir init statement only once every member reads the new check value (#2723).** Until the cluster feature `unseal-check-algorithm-header` is active, preparing or claiming one is refused; a standalone node waits for nothing.
- **Nodes on either side of this change do not find each other by multicast (#2723).** Each drops the other's announcements as unauthenticated. Upgrade every node, or use another discovery method during the upgrade.
