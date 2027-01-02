Fixed:

- **A user or role slot whose return fails is no longer lost (#3644).** When a delete or a failed create could not give its unit of `max_users` or `max_roles` back, the error was dropped and the unit stayed counted for good, so the tenant was refused below its limit. The failure is now logged with the tenant and the resource, and the node that owes the unit returns it before the tenant's next create of the same kind. The owed unit is kept in memory: one that is still owed when the node stops stays counted.
