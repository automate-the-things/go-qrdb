Changed:

- **Clients dial with TLS 1.3 only (#2856).** The enrolment client no longer
  accepts a member that speaks only TLS 1.2. The enrolment client, the Go SDK's
  file-based TLS settings, the REST peer fetch, the replica forwarders and the
  remote GPU index client now build their TLS configuration with the one shared
  constructor. Every check they made on their peer stays.
- **The remote GPU index client refuses half a client certificate (#2856).** A
  `TLSCert` without a `TLSKey`, or the reverse, is now an error. Before, the
  client connected without the certificate, and without TLS if no CA was set.
