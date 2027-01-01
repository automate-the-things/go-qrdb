Fixed:

- **A delegation is trusted by the node that issued it as soon as it is answered (#3818).** A delegation issued right after its tenant was created could be refused by that same node with `certificate signed by unknown authority` until the node rebuilt its client trust. Issuing or minting a delegation now brings the node's client trust up to date before it answers, as signing and enrolling a certificate do. A rebuild that fails is logged and does not fail the issuance.
