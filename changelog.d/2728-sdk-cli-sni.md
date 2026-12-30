Added:

- **A client can set the TLS server name (#2728).** The SDK option
  `transport.WithTLSServerName` (`sdk.WithTLSServerName`) and the CLI flag
  `--tls-server-name` set the name sent as SNI and checked against the server's
  certificate, whatever address is dialled, on every transport that uses TLS.
