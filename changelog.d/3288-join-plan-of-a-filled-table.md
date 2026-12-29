Fixed:

- **A join over tables that were just filled no longer takes minutes (#3288).** The SQL planner kept the row count of a table it had counted while the table was empty for ten seconds, planned joins as if reading the whole table were free, and read it again for every joined row. Rows a node commits now reach its planner's row estimate at once, as soon as they at least double the table.
