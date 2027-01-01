Fixed:

- **A merged last chunk holds the overlap once (#2972).** When the `fixed`
  chunk strategy merges a last chunk below `chunk_min_size` into the chunk
  before it, the overlap text is no longer repeated, and the chunk's length is
  the span of the source text. Documents already ingested keep their chunks
  until they are ingested again.
- **The MCP RAG tools refuse JSON they cannot read (#2972).** `qrdb_rag_ingest`
  with a malformed `metadata` and `qrdb_rag_query` with a malformed `filter`
  answer a tool error. Before, the document was stored without its metadata,
  and the query ran without its filter.
