Fixed:

- **Documents without the hash field no longer overwrite each other (#2926).**
  An insert into a `field_hash` collection that carries neither the hash field
  nor an `_id` is refused as an invalid argument that names the field, and
  nothing is stored; such documents were all stored under ID 0. `_id` is refused
  as the hash field of a new collection. A document already stored under ID 0
  stays until its collection is dropped.
- **A failed document read is no longer reported as "not found" (#2926).** Get,
  update and delete answer not-found only when the document is absent; any other
  read failure is returned with its cause.
