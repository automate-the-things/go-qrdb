Fixed:

- **An embedding reply entry without an index is refused (#3642).** The OpenAI-compatible and Voyage providers took an entry with a missing or null `index` as index 0, so a vector could be stored for the wrong text. Such a reply is now refused as incomplete, and the error names the entry that has no index. An explicit index 0 is accepted as before.
