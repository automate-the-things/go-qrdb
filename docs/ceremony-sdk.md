# Ceremony SDK Exposure

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> Companion reference; the feature folders under `docs/` are the contract and win on any disagreement.

<!--
Copyright 2026 Jeremy Hahn
Licensed under the Apache License, Version 2.0
-->

This document describes the ceremony service as exposed through the go-qrdb
SDK: the protocol flow, the SDK client interface, transport coverage and a
first-run program. The requirements contract is [ceremony/](ceremony/); share
holders are [shamir-custody/](shamir-custody/); the first-boot walkthrough is
[firstboot/user.md](firstboot/user.md).

## Protocol Flow

The initialization ceremony follows a linear state machine. The state strings
are `awaiting_init`, `enrolling` and `operational` (`pkg/ceremony/types.go`):

```
awaiting_init --> enrolling --> operational
```

### Single-Admin Mode (threshold < 2)

```
1. CeremonyInitialize   -- provisions PINs, issues the server certificate; operational at once
```

### M-of-N Mode (threshold >= 2)

```
1. CeremonyInitialize          -- enrols the named share holders (officers and custodians,
                                  each from a CSR), has the barrier split its unseal key
                                  to them, returns each holder's CA-issued certificate;
                                  enters enrolling
2. BarrierClient.ShareClaimBegin / ShareClaimComplete
                               -- each holder claims its sealed envelope, once, over a
                                  connection presenting its certificate
3. CeremonyStatus              -- operational once every holder has claimed
```

`CeremonyInitialize` must also name the bootstrap admin's credential path:
exactly one of `AdminCSRPEM` (sign a CSR), `AdminCertPEM` (bring your own
certificate) or `AdminGenerate` (the server generates the key pair; for
development and evaluation only). A request that selects none is refused with
`*NoAdminCredentialSelectedError`. A generated key is returned once, in
`AdminKeyPEM`, and the server keeps no copy.

`CeremonySignCSR` issues a holder certificate (`so` or `custodian`, never a
login certificate) under the SO PIN. It is a `PreOperationalOnly` verb
(`pkg/api/sealedwindow/sealedwindow.go`), and `SignCSRInit`
(`pkg/ceremony/ceremony.go`) refuses every call unless the ceremony state is
`enrolling`. The sealed listener serves it without session authentication
only during `awaiting_init` and `enrolling`, while the cluster CA key exists
only as the in-memory bootstrap key and there is no IAM plane to
authenticate against. Once the ceremony is `operational`, both the sealed
listener and the node's authenticated API refuse it. An officer who already
holds a certificate unseals with it on every later restart, which needs only
the public CA certificate, never this verb.

## SDK CeremonyClient Interface

Defined in `sdk/go/transport/client.go`:

```go
type CeremonyClient interface {
    CeremonyInitialize(ctx context.Context, req *CeremonyInitializeRequest) (*CeremonyInitializeResponse, error)
    CeremonyStatus(ctx context.Context) (*CeremonyStatusResponse, error)
    CeremonySignCSR(ctx context.Context, req *SignCSRInitRequest) (*SignCSRInitResponse, error)
}
```

Each method delegates to the method of the same name on `CeremonyServicer`
(`pkg/service/ceremony_service.go`). The request types are in
`sdk/go/transport/ceremony_types.go`:

| Type | Fields |
|---|---|
| `CeremonyInitializeRequest` | `SOPin`, `UserPin` (both `transport.Secret`, a `[]byte`), `Threshold`, `Policy`, `Officers`, `Hostname`, `SANs`, `AdminCSRPEM`, `AdminCertPEM`, `AdminCertPoolPEM`, `AdminGenerate`, `SOUsername`, `SOCSRPEM`, `SOCertPEM`, `SOChainPEM`, `Secret`, `CredentialSealStrategy` |
| `CeremonyOfficerRequest` | `Username`, `Role` (`transport.RoleSecurityOfficer` or `transport.RoleCustodian`), `CSRPEM`, `EncryptionKEM`, `EncryptionKey`, `Factors`, `Designated` |
| `CeremonyInitializeResponse` | `SPKIPin`, `CACertPEM`, `TLSCertPEM`, `State`, `ShareCount`, `Holders` (`[]CeremonyHolderCert{Username, Role, CertPEM}`), `AdminCertPEM`, `AdminKeyPEM`, `AdminCredentialSource`, `SOCertPEM` |
| `CeremonyStatusResponse` | `State`, `SPKIPin` |
| `SignCSRInitRequest` | `Username`, `SOPin`, `CSRPEM`, `Role` |
| `SignCSRInitResponse` | `CertPEM` |

The transport consumes and zeroes `SOPin` and `UserPin` on every
`CeremonyInitialize` call, success or failure. Build a new request for each
attempt.

## Transport Coverage

Every SDK transport (embedded, REST, gRPC, Unix, QUIC and MCP) implements
`CeremonyClient` with a compile-time interface assertion. The REST routes are
`POST /v1/ceremony/initialize`, `GET /v1/ceremony/status` and
`POST /v1/ceremony/sign-csr`, registered in `pkg/api/rest/server.go` and
handled in `pkg/api/rest/handlers_ceremony.go`.

## First Run

A fresh node starts in `awaiting_init` and serves the ceremony on its sealed
listener without client authentication. The program below connects over REST,
reads the state and runs a single-admin ceremony. It selects the generated
admin credential, so it is suitable for evaluation only.

```go
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
)

func main() {
	ctx := context.Background()

	caPEM, err := os.ReadFile("ca.pem") // the node's CA certificate
	if err != nil {
		log.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)

	t, err := rest.New(
		transport.WithAddress("db.example.com:63002"),
		transport.WithTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}),
	)
	if err != nil {
		log.Fatal(err)
	}
	client, err := sdk.NewClient(t)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	if err := client.Connect(ctx); err != nil {
		log.Fatal(err)
	}

	st, err := client.Ceremony().CeremonyStatus(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("state:", st.State) // awaiting_init on a fresh node

	resp, err := client.Ceremony().CeremonyInitialize(ctx, &transport.CeremonyInitializeRequest{
		SOPin:         transport.Secret("so-pin-value"),
		UserPin:       transport.Secret("user-pin-value"),
		Threshold:     1, // below 2: single-admin mode
		AdminGenerate: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("state:", resp.State, "spki pin:", resp.SPKIPin)
	// resp.AdminKeyPEM is returned once; store it now.
}
```

The `qrdb` command line runs the same verbs; see [ceremony/cli.md](ceremony/cli.md).

## M-of-N Example

```go
initResp, err := client.Ceremony().CeremonyInitialize(ctx, &transport.CeremonyInitializeRequest{
    SOPin:         transport.Secret(soPIN),
    UserPin:       transport.Secret(userPIN),
    Threshold:     2,
    AdminGenerate: true,
    Officers: []transport.CeremonyOfficerRequest{
        {Username: "alice", Role: transport.RoleSecurityOfficer, CSRPEM: aliceCSR},
        {Username: "carol", Role: transport.RoleCustodian, CSRPEM: carolCSR},
    },
})
if err != nil {
    return err
}
for _, h := range initResp.Holders {
    deliver(h.Username, h.CertPEM) // out of band, to each holder
}

// Each holder, over a connection presenting its own certificate:
begin, err := holderClient.Barrier().ShareClaimBegin(ctx, &transport.ShareClaimBeginRequest{Username: "alice"})
// ... sign the raw nonce bytes with alice's key ...
env, err := holderClient.Barrier().ShareClaimComplete(ctx, &transport.ShareClaimCompleteRequest{
    Username: "alice", NonceHex: begin.NonceHex, Signature: sig,
})
```
