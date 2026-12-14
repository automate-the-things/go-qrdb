Changed:

- **The object-storage-credential-handle row is complete (#1566).** The object-storage adapter reads each credential file it is given into a go-enclave protected-memory handle, and go-objstore copies the credential out of the handle for the call and never retains it; go-qrdb never holds a plaintext copy. Credential rotation stays with #1548.
