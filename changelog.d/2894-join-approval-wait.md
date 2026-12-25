Fixed:

- **A dropped connection no longer ends a join that is waiting for approval (#2894).** Once the signing member has queued a tokenless join request, the joining node logs a dropped connection, a timeout or a rate-limit refusal and retries at `join_approval_poll_interval`, on both join transports. A rejection, a certificate or pin failure, and any error before the request is queued still end the join.
