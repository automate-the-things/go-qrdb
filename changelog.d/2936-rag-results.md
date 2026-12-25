Fixed:

- **A filtered RAG query or vector search returns the matches that exist (#2936).** It looks past nearer vectors that do not match until it has `top_k` (or `k`) matches or has looked at the 10,000 nearest. Before, only the first few candidates were compared with the filter, so matching results were left out. The filter of a vector search now also applies when the request does not ask for metadata.
- **RAG document lists have a stable order (#2936).** Documents are listed in ID order, so pages neither repeat nor miss one, and a document record that cannot be decoded fails the list instead of being left out.
- **Document metadata cannot redirect a RAG result (#2936).** A document's own `doc_id`, `chunk_index` or `namespace` no longer replaces the values that lead from a vector to its chunk text. Ingest a document that used those names again to correct its stored vectors.
- **A failed store read is no longer reported as missing data (#2936).** A RAG query fails when a chunk's text cannot be read, and a delete reports the real cause. Before, the query left the result out and the delete answered not-found. A vector search likewise fails when a candidate cannot be read.
