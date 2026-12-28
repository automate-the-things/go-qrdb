Changed:

- **A node key delivery is bound to its suite and to the recipient's offer (#2721).** The delivery envelope names the HPKE suite it is sealed under and the suites the recipient offered, and both are part of the HPKE info, so a delivery whose suite or offer was rewritten on the way does not open. The changed envelope is key-delivery wire version `qrdb-keydelivery/2`, which takes the place of version 1: a node of an earlier build and a node of this one refuse each other's key deliveries with the wire-version error.
