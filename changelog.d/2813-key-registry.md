Changed:

- **`database_defaults.raft.cluster_mode` is the name of the default cluster mode (#2813)**: the former spelling `clusterMode` is still read from a configuration file, with the same result; a file with both spellings is refused. The API field `clusterMode` is unchanged.
