Changed:

- **The QUIC API server serves a stream through an internal seam (#2857).** Request handling no longer depends on the QUIC library's connection and stream types, so a later change can serve the node API on a stream of a QUIC link. No behaviour changes.
