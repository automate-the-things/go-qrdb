Added:

- feat(permission): a permission can be reserved for one service principal (`permission.ReserveFor`, read with `permission.ReservedHolder`): the role verbs refuse it with `*role.ReservedPermissionError`, `permission.All()` and every wildcard leave it out, and the authorizer refuses it to every other identity before any role, token scope, delegation or policy counts. No permission is marked yet, so no caller sees a change.
