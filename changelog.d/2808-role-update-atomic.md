Fixed:

- **Two updates of one role no longer undo each other, and a failed rename
  keeps the old name (#2808).** A role update, and the built-in role
  reconcile, now commit only against the record they read, and are applied
  again when another writer changed it first. A rename takes the new name
  before it writes the role and gives the old name up after. Before, a rename
  whose write failed left the role unreachable by name, and two roles renamed
  to one name at the same moment could both succeed.
