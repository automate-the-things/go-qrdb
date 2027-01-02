Added:

- **Holds are proved on three members and documented (#2859).** A hold placed on one member is answered on every member, and a member without quorum still answers that a held target is held. Each member raises one event for a placing and one for a lifting. A target two sources hold is active only once both have lifted, and neither lifts the other's hold. [docs/holds](docs/holds/) says how an embedder registers its kinds and sources, places and lifts holds, asks and listens.
