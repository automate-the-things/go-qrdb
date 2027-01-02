# Recorded handshakes

The first bytes real clients sent, in hexadecimal. In a `tls-*` file the one
line is everything the client sent on its TCP connection. In a `quic-*` file
each line is one UDP datagram, in the order it arrived. No server answered.

Every recording that names a server names `acme.tenants.example`; the two RFC
packets name `example.com`.

| File | Client |
|---|---|
| `tls-openssl.hex`, `tls-openssl-tls12.hex` | OpenSSL 3.5.10 `s_client`, TLS 1.3 and `-tls1_2` |
| `tls-openssl-fragmented.hex` | the same with `-max_send_frag 512`: the hello spans four records |
| `tls-openssl-no-sni.hex` | the same with `-noservername` |
| `tls-curl.hex` | curl 8.14.1 with OpenSSL 3.5.10 |
| `tls-go.hex` | Go 1.27.5 `crypto/tls` |
| `quic-v1-go.hex`, `quic-v2-go.hex` | quic-go v0.66.0 with an X25519 key share only |
| `quic-v1-go-two-initials.hex`, `quic-v2-go-two-initials.hex` | quic-go v0.66.0 with its default key shares: the hello spans two datagrams |
| `quic-v1-openssl.hex`, `quic-v1-openssl-no-sni.hex` | OpenSSL 3.5.10 `s_client -quic`, the second with `-noservername` |
| `quic-v1-rfc9001-a2.hex` | the client Initial of RFC 9001, appendix A.2 |
| `quic-v2-rfc9369-a2.hex` | the client Initial of RFC 9369, appendix A.2 |
