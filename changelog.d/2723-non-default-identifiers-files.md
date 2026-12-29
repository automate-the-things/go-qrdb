Added:

- **Encrypted files, record names, check values, root tokens, volume keys and multicast frames can carry another algorithm (#2723).** A file whose header names ChaCha20-Poly1305, a volume key record or an unseal key check value that names HKDF-SHA-512, and a record-name key or a multicast frame that names HMAC-SHA-512 are read with the algorithm they name. FIPS 140 mode refuses ChaCha20-Poly1305. What is written does not change: the defaults stay AES-256-GCM, HKDF-SHA-256 and HMAC-SHA-256, and no setting selects another algorithm yet.
