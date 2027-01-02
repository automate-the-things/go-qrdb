Fixed:

- **A watch record that cannot be read hides no other watch (#2231).**
  `qrdb vlog watch list` prints the readable watches, names the record it cannot
  read, and fails. `qrdb vlog watch delete` removes such a record.
