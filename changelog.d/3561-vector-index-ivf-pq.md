Added:

- **The vector index type `ivf_pq` (#3561).** A vector namespace can be created with an inverted-file index that holds a product-quantized code of each vector instead of the vector. REST, gRPC, the unix socket, QUIC, MCP, the embedded transport, the CLI (`--index-type ivf-pq`) and the Go and TypeScript SDKs create, search, rebuild and report it.
  - The `index_config` keys are `num_centroids`, `default_nprobe`, `num_subvectors` and `num_bits`. A value out of range, or a `num_subvectors` that does not divide the dimension, is refused with an error that names the key, at creation, update and rebuild. A rebuild request carries its `index_config` on every transport.
  - The stored vectors stay whole. A get returns the vector as written, and a search ranks its best candidates by exact distance. Every distance metric is supported.
  - A search is refused until the namespace holds enough vectors to train the index, 256 with the defaults.
  - A create waits for the `vector-ivf-pq` cluster feature to be active.
  - The IVF index package now quantizes when its configuration asks for it. The setting was ignored before.
