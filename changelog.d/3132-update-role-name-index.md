Fixed:

- **An `UpdateRole` refused before its first write no longer moves the role's
  name (#3132).** A rename changed the name index before the rest of the
  request was checked, so an invalid permission left the role unreachable by
  its name and reachable by the one it was refused. The request is now
  validated first, and the record and both index entries change in one step
  where the store offers it. Two renames to one name can no longer both
  succeed.
- **A rename that cannot finish the name index says so (#3132).** Where the
  store does not offer that step, a rename can commit and fail to remove its
  old index entry: the role then resolves under its new name, the old name
  stays taken, and `UpdateRole` returns an `IndexCompensationError`. It returns
  the same error, and keeps both entries, when it cannot tell whether its
  write was made. An update whose outcome is unknown is no longer applied a
  second time, which could undo a later change, and an MCP node forwards an
  update to the leader only when the update's own write was refused.
- **A rename and an index repair leave each other's entries alone (#3132).**
  `RepairIndexes` writes index entries only for the record it read, and
  returns an error when a rename comes first. A rename removes its old entry
  only while it is the one the rename read. An entry claimed since, by a new
  role with the same id and name too, stays.
- **`RepairIndexes` refuses a role that is being deleted (#3132).** It returns
  a `RoleDeletingError`, and gives back the entries it wrote when the delete
  starts during the repair.
- **`UpdateRole` and `DeleteRole` write the record they read (#3132).** A
  stored role whose id is not valid UTF-8 can be renamed, updated and deleted
  by that id. A delete marks the role it read in one conditional step on every
  store that offers one.
- **`DeleteRole` removes the record it marked and the index entries it read
  (#3132).** They go in one step where the store offers it, and otherwise one
  by one, each only while it holds the bytes that were read. A record that
  changed after the mark stays, and `DeleteRole` returns
  `tenant.ErrConcurrentUpdate`. An entry that names another role stays.
- **A delete or a rename that stalls leaves a new role with the same id alone
  (#3132).** Each role record, and each index entry written on its own, now
  holds a generation that no other has, so a late removal does not match what
  a new role wrote. Roles and entries stored before stay valid. An earlier
  version does not read an entry with a generation: on a cluster with mixed
  versions, create and rename roles after every node is upgraded.
- **`DeleteRole` is refused on a store without a conditional write (#3132).**
  It returns `ErrStoreNotAtomic` and changes nothing, as create and rename do.
- **A role name that is not valid UTF-8 is refused on create and on rename
  (#3132).** The name index and the record kept different spellings of it, so
  the role was found under neither.
