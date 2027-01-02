Added:

- **`pkg/crypto/algparams` knows ChaCha20-Poly1305, and HKDF and HMAC over SHA-384 and SHA-512 (#2723).** A wrapped key, a wrapped root key, an encrypted backup, a credential data key and a tenant data encryption key whose algorithm header names ChaCha20-Poly1305 are opened with it. FIPS 140 mode refuses that identifier before a key is used. What is written does not change: the defaults stay AES-256-GCM, HKDF-SHA-256 and HMAC-SHA-256, and no setting selects another algorithm yet.
