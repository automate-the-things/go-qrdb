Fixed:

- **A Shamir database create without share-holder custody is always a permanent refusal (#3250).** On a loaded node the refusal could come after the 10 s create deadline and was then answered as `DatabaseCreateTimeoutError` (503 / `UNAVAILABLE`), telling the caller to retry a create that can never succeed. The database manager now checks custody before it writes a directory or a catalog record, and the refusal stays `ShamirCustodyNotConfiguredError` (409 / `FAILED_PRECONDITION`) even when the deadline has passed. A create the deadline cuts short is still the retryable timeout.
