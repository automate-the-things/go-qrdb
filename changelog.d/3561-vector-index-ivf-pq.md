Added:

- **The vector index type `ivf_pq` (#3561).** A vector namespace can be created with an inverted-file index that holds a product-quantized code of each vector instead of the vector. REST, gRPC, the unix socket, QUIC, MCP, the embedded transport, the CLI (`--index-type ivf-pq`) and the Go and TypeScript SDKs create, search, rebuild and report it.
  - The `index_config` keys are `num_centroids`, `default_nprobe`, `num_subvectors` and `num_bits`. A value out of range, or a `num_subvectors` that does not divide the dimension, is refused with an error that names the key, at creation, update and rebuild. A rebuild request carries its `index_config` on every transport. `qrdb vector namespace create` takes them as `--index-param`.
  - The stored vectors stay whole. A get returns the vector as written, and a search ranks its best candidates by exact distance. Every distance metric is supported, and the TypeScript SDK's `DistanceMetric` has `3` for Manhattan.
  - The answers to a create, a search and a rebuild carry the index type, on every transport and in the CLI and the SDKs.
  - A search is refused until the namespace holds enough vectors to train the index, 256 with the defaults. That includes an empty namespace.
  - A create waits for the `vector-ivf-pq` cluster feature to be active. Over gRPC, the unix socket and QUIC the Go SDK and the CLI send it only to a server whose capability report lists that feature, and return `CapabilityUnsupportedError` otherwise; reading the report needs `admin:capabilities`.
  - The gRPC, unix and QUIC servers refuse an index type value they do not know with `INVALID_ARGUMENT`.
  - The Go SDK returns `CapabilityUnsupportedError` for a rebuild with `index_config` when the server's answer shows that it did not read it.
  - The IVF index package quantizes when its configuration asks for it. An index file that asks for it and holds whole vectors is refused by name.
