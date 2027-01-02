Changed:

- **An unreadable Pebble compare refuses its transaction (#1787).** A Pebble
  transaction compare whose read faults refuses the transaction instead of
  reading the key as absent.
