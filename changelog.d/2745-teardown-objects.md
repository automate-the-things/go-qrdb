Added:

- **Deleting a tenant deletes its objects (#2745).** A node with a set of
  object backends deletes the tenant's objects on each of them before the rest
  of its home. While a backend does not answer, the deletion fails, and
  running it again finishes it. No option gives a node such a set yet.
