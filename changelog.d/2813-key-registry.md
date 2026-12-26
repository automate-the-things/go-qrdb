Changed:

- **`database_defaults.raft.cluster_mode` is the name of the default cluster mode (#2813)**: a configuration file that still uses the former spelling `clusterMode` is refused as an unknown key, so rename it before the upgrade. The API field `clusterMode` is unchanged.
