Fixed:

- **A database settings update is no longer undone on the node that made it (#3111).** A node that read the database's catalog record just before an update of the protocol, etcd or SQL settings committed could put the older settings back after it, so a disabled etcd listener could start again. The older read is now made again. An update whose catalog write fails also leaves the node on the settings the record holds.
