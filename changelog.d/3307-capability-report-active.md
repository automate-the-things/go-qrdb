Fixed:

- **A clustered node's capability report lists a gated feature only once the cluster has activated it (#3307).** `activeFeatures` named every feature of the build on a clustered node, active or not. A member add through the admin service is now also proposed only on the system-shard configuration its admission checked, so two adds at the same time cannot both pass the release check.
