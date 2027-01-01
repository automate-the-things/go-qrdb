Changed:

- **CI: the CI Gate job has no token rights.** The job reads the results of the
  jobs it needs and nothing else, so it declares `permissions: {}`, and a test
  requires it.
