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
  second time, which could undo a later change.
- **A role name that is not valid UTF-8 is refused on create and on rename
  (#3132).** The name index and the record kept different spellings of it, so
  the role was found under neither.
