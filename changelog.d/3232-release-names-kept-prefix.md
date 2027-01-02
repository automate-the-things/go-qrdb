Fixed:

- **A released database in the node's bucket names the objects it leaves
  (#3232).** When a node releases a database whose catalog record is gone and
  the database has no `objstore` block of its own, it now logs the warning it
  logs for a database with one, with the bucket prefix the objects stay under.
  No object is deleted.
