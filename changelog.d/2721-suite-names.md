Changed:

- **The share-envelope suites have new names (#2721).** A suite is now named by its KEM, KDF and AEAD, as in the go-xkms agility contract: `dhkem-p256` is `DHKEM-P-256/HKDF-SHA-256/AES-256-GCM`, `dhkem-p384` is `DHKEM-P-384/HKDF-SHA-384/AES-256-GCM`, `dhkem-x25519` is `DHKEM-X25519/HKDF-SHA-256/AES-256-GCM` and `mlkem768-x25519` is `DHKEM-X25519+ML-KEM-768/HKDF-SHA-256/AES-256-GCM`. The old names are not read: a registration, officers file or envelope that carries one is refused as an unknown suite. The Go constants keep their names and take the new values.
