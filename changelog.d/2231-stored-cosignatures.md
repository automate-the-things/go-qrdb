Added:

- **A verifiable log stores the cosignatures of its checkpoints (#2231).** The
  log service creates a log with its cosigners and threshold, and
  `AddCosignatures` takes a checkpoint note with their lines, verifies each
  one, stores them with the log's checkpoint on every replica and reports
  whether the threshold is met. A note with another text, a bad line or a line
  of an unknown cosigner is refused whole; a cosigner's newest line is kept.
  The writes need the `verifiable-log-cosignatures` feature. No transport
  serves it yet.
