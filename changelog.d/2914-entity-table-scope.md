Fixed:

- **An entity table opens only from the database it is scoped to (#2914).** A DAO entity built with `dao.WithDatabase` could be opened by name over SQL from every database, and it hid a relational table or collection of that name there. It now opens only where `SHOW TABLES` lists it. An entity registered without a database still opens everywhere, and an entity type registered with upper-case letters, which was listed but could not be opened, now opens in any case.
- **`qrdbd` no longer serves the test table `bridge_users` (#2914).** The daemon registered it in every build, which hid a user's own table of that name. Only a build with the test-only `qrdb_bridgetest` tag registers it now.
