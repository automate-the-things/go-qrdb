Fixed:

- **Time-series queries, deletes and retention stay inside one metric (#2931).** With metrics `disk` and `disk:0`, deleting `disk` or expiring its points also removed points of `disk:0`, and queries and aggregates of `disk` could include them. A delete without an end time now removes every point up to the largest timestamp on every replica; it used each replica's own clock. Points already deleted are not restored.
- **Two time-series tag sets never share a key (#2931).** Points with the tags `a` = `1;b:2` and with `a` = `1`, `b` = `2` at one timestamp replaced each other. `:` and `;` are now ordinary characters in metrics, tag keys and tag values. A point whose key would be longer than 65535 bytes is refused.
- **A delete never reaches past the bounds it was given (#2931).** A bound of 0 or before 1970 was read as no bound, so a delete from -2 to -1 ns removed the whole series. An empty `start_ns` or `end_ns` on the REST delete, and a bound that is no number in the MCP tool, are refused.
- **A point key that is too long is refused as bad input (#2931).** The caller gets 400 / `INVALID_ARGUMENT`, not an internal error.
