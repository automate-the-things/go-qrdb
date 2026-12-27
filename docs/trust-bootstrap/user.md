# Trust Bootstrap — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

How a client that has never spoken to a server gets a CA bundle it can actually
trust.

**Read this first:** the `qrdb bootstrap` verbs do not work. Every one of
them exits with a "pending backend" error; the implementation is go-xkms's.
Obtaining a bundle by hand, as described below, does work.

## The problem

You need the server's CA certificate before you can verify the server's TLS. If
you just download it over the connection you have not verified, anything that
can answer can hand you its own root and you cannot tell. You need one trusted
fact that reached you by a different route: the certificate file itself, or its
fingerprint.

## Getting a bundle

**Copy it out of band.** Get `ca.pem` from the server's data directory by a
channel you already trust, such as configuration management or a signed
artifact. Copy `ca.pem` only, never a key file. A server started on explicit TLS
files uses the CA file its operator supplied instead.

**Or fetch it from the bootstrap endpoint, and verify it independently.**

```bash
curl -k https://db.example.com:63002/v1/ca/bootstrap -o ca-bootstrap.pem
openssl x509 -in ca-bootstrap.pem -noout -fingerprint -sha256
```

Compare the fingerprint with one you were given by another channel. The `-k`
means you are downloading over an unverified connection, so the comparison
**is** the security.

`63002` is the default admin port.

## Using the bundle

```bash
qrdb --server https://db.example.com:63002 \
     --ca-file ca-bootstrap.pem \
     --cert-file client.pem --key-file client-key.pem \
     barrier status
```

## Checking a server before you have credentials

```bash
curl -k https://db.example.com:63002/v1/config/initialized
```

An unsealed server answers `{"initialized": true}` or `{"initialized": false}`.
A server that runs without encryption answers `false`. A sealed server answers
503; ask it `/v1/barrier/status` instead. A server awaiting its admin credential
also answers 503; see [../firstboot/user.md](../firstboot/user.md).

## Troubleshooting

**`qrdb bootstrap auto` (or any mode) fails immediately.** Expected. Obtain the
bundle by hand as above. If the error is a connection error, the command could
not reach the server; reaching it only gets you the "pending backend" error.

**`/v1/ca/bootstrap` returns 404.** The server has no bootstrap bundle to
serve. A node started on explicit TLS files serves none. Get the CA certificate
out of band instead.

**`/v1/ca/bootstrap` returns 503.** The server is sealed, it is awaiting its
admin credential, or it is embedded in a host application that could not supply
the bundle. Unseal it, finish the admin enrollment, or get `ca.pem` out of band.

**You are not sure whether the bundle you downloaded is the right one.** Then
you do not have trust yet. Compare its fingerprint with a value that reached you
by a different channel, or copy the file directly from a source you already
trust.

**You confused this with `qrdb init`.** `init` is the *server* being set up for
the first time; see [../firstboot/user.md](../firstboot/user.md). This is a
*client* establishing trust to a server that already exists.

**You confused this with joining a node to a cluster.** A joining `qrdbd` node
fetches the cluster CA through its own `--bootstrap-*` flags, which do work. See
[../clustering/user.md](../clustering/user.md#adding-a-node-member-side-csr-join).
