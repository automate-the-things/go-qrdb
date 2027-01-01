Changed:

- **An index is created only in the form that records its definition (#3422).**
  On a new cluster, a create of a new index sent before every member's index
  features are enabled was accepted in a form that left no record of the
  definition, so a member that restarted or recovered from a snapshot no longer
  served the index or enforced its unique values until it was created again.
  Such a create is now refused with a retryable error (503 / `UNAVAILABLE`)
  until the features are enabled, a few seconds after the cluster starts, and
  the registration of an entity's indexes inside the server waits up to 30
  seconds for them. A create naming an index that exists is answered as before,
  and a standalone node creates at once.
