Fixed:

- **Removing old backup run records keeps a run that gained a capture (#3802).** The removal of a schedule's old run records checked only that the member still held its claim. A run that recorded a capture after the records were read could still lose its record, and with it the only note of that capture. Each delete now also requires the record to be exactly as it was read; when one changed, the records are read again.
