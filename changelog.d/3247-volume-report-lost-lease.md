Fixed:

- **A node's volume report is written again at once when its lease is lost
  (#3247).** A lease that ended just before the report was written left the
  node without a report until the next refresh, 5 seconds later, and a tenant
  move to that node was refused. The node now takes a new lease and writes the
  report once more in the same pass.
