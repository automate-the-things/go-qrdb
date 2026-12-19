Fixed:

- **An encryption migration no longer deletes a `.keyed` directory it did not create (#2102).** A store whose `<dir>.keyed` sibling already exists is refused with `database.ErrMigrationForeignStaging` and the sibling is left in place; the migration journals each store before staging it and, on rollback, removes only the staging copies it recorded, reporting any removal failure (naming the store) with the error that caused the rollback.
