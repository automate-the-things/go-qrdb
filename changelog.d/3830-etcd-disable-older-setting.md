Fixed:

- **Turning a database's etcd protocol off no longer answers with the refusal of the setting it replaces (#3830).** A lookup of the database that had read its catalog record just before the update could put the enabled setting back on the node after the update was recorded, so the update sometimes failed with that setting's start error, such as `refusing to serve database ... without authentication`. The node now keeps the recorded update, and the listener stays off.
