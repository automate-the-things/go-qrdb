Added:

- **Four post-quantum share-envelope suites that FIPS 140 mode allows (#2721).** A share holder's envelope key can be ML-KEM alone (`ML-KEM-768/HKDF-SHA-256/AES-256-GCM`, `ML-KEM-1024/HKDF-SHA-384/AES-256-GCM`) or a hybrid with a NIST curve (`DHKEM-P-256+ML-KEM-768/HKDF-SHA-256/AES-256-GCM`, `DHKEM-P-384+ML-KEM-1024/HKDF-SHA-384/AES-256-GCM`). `keydelivery.NewDecrypter` opens an envelope of each with a key that stays on a device. The two X25519 suites remain refused in FIPS 140 mode.
