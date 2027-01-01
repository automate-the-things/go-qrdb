Fixed:

- **A SQL scan of a document collection returns every document (#3355).** A
  `SELECT`, `COUNT(*)` or join over a collection of more than 10,000 documents
  left out the rest without an error.
