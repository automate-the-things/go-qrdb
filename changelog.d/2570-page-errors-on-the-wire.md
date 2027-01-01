Added:

- **The refusals of an index page read have a class and a wire form (#2570).**
  `*index.PageLimitError` and `*index.InvalidPagePositionError` answer
  InvalidArgument and `*index.PageUnsupportedError` answers FailedPrecondition,
  where each was an Internal error. Every transport carries them as a
  structured refusal, and the Go SDK rebuilds the same typed error with its
  fields. The page call itself follows in a later change.
