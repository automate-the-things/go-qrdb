Added:

- **Cosigner keys of a verifiable log name their type and party (#2231).** A
  log descriptor's cosigner key carries its type, `ed25519` or `ml-dsa-44`,
  and the party that holds it; a key without either is refused. The threshold
  counts parties, and a party with two keys counts once, when both cosigned.
  An ML-DSA-44 cosignature signs the `CosignedSubtree` structure of C2SP
  `tlog-cosignature`.
