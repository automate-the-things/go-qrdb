Fixed:

- **A refused or failed `UpdateRole` no longer moves the role's name (#3132).**
  A rename changed the name index before the rest of the request was checked,
  so an invalid permission left the role unreachable by its name and reachable
  by the one it was refused. The request is now validated first, and the
  record and both index entries change in one step where the store offers it.
  Two renames to one name can no longer both succeed.
