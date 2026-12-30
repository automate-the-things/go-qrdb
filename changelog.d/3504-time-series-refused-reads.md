Fixed:

- **A time-series read with wrong arguments is answered as an invalid argument
  (#3504).** A range whose end is before its start, a zero timestamp, an empty
  metric, a percentile outside 0 to 100 or an unknown aggregation that the
  store refused came back as an internal error, a 500 on REST. It is now a 400
  on REST and `INVALID_ARGUMENT` on gRPC, Unix, QUIC and MCP, as a refused
  write already was.
