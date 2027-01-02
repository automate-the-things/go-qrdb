Fixed:

- **A tenant with a storage quota can delete in a transaction on a state machine without revision history (#3823).** The quota check added reads to a transaction that deletes a key, to credit the bytes the delete frees. A state machine that keeps no revision history refuses a read inside a transaction, so the whole transaction failed. It now runs as the caller wrote it, and its deletes are not credited to the quota at once.
