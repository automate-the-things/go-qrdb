Added:

- **The replicated record of a hold (#2859).** A hold names a kind of target, a target, the source that holds it, a reason, who asked and when. It is stored in the system tenant's store under `__sys:holds/`, one record per kind, target and source, and the embedded key-value, MVCC, watch, transaction and batch services refuse every client read and write under that prefix. Nothing places a hold yet.
