Fixed:

- **A settings update of a database is no longer undone on the node that made
  it (#3183).** An update of the etcd, MySQL, PostgreSQL or SQL settings that
  ran while the same node was following the database's catalog record could be
  replaced in memory by the older record, so disabling etcd could fail or leave
  its listener running until the next follow. An update whose record cannot be
  written now also leaves the node on the recorded setting.
