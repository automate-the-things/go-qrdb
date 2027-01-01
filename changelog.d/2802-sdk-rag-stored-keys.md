Added:

- **The Go SDK builds the names of a RAG document's stored parts (#2802).** Under the `qrdb_vector` build tag, `RAGDocumentKey`, `RAGChunkKeyPrefix`, `RAGChunkKey` and `RAGChunkNumber` give the keys of a document's record and chunk texts, and `RAGChunkVectorID` the ID of a chunk's vector. They are the functions the pipeline itself stores and reads with. The stored bytes are unchanged.
