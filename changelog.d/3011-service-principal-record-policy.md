Changed:

- **A policy's service subjects resolve to the service's record (#3011).** An ABAC `allow` that names a service under `subjects.services` applies only while an active record of that name exists in the policy's tenant, so an allow written before this release stops applying until the record is created there. A `deny` that names a service keeps applying, with a record or without. An entry is the service's name, or `id:` and the identifier of its record; an identifier without `id:` is read as a name.
