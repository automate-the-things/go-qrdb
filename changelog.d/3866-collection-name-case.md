Fixed:

- **A collection whose name has a capital letter opens as a SQL table (#3866).** A collection `Orders` was listed as a table, but reading or writing it over the MySQL or PostgreSQL protocol answered "table not found", and so did `information_schema`. SQL now finds a collection under any spelling of its name. When several names differ only in case, the exact spelling wins, then the all-lower-case name, then the first in byte order. A collection whose record cannot be read is now reported as an error instead of as a missing table.
