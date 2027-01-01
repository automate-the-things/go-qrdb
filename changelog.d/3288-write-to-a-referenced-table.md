Fixed:

- **A write to a table that foreign keys point at no longer slows down with every table in the database (#3288).** The server read and decoded every table definition once for each table the write could reach through a foreign key. It now reads them once per statement, and decodes only the foreign keys.
