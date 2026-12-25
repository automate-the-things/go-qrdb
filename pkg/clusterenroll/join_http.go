// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterenroll

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jeremyhahn/go-truststrap/pkg/spkipin"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// JoinHTTPPath is the REST path of the SPKI/Direct member-side CSR-sign
// route (pkg/api/rest's handleClusterJoin), registered on the regular
// (post-unseal) admin HTTPS listener alongside /v1/ca/bootstrap. It is the
// canonical wire contract both the client here and the server in
// pkg/api/rest agree on; pkg/api/rest imports this constant rather than
// restating it.
const JoinHTTPPath = "/v1/enroll/join"

// joinHTTPMaxResponseSize bounds the response body read, mirroring
// truststrap's own bundle-fetch limits.
const joinHTTPMaxResponseSize = 1 << 20

// JoinHTTPClientOptions configures a joiner's CSR submission over the
// SPKI-pinned or Direct HTTPS join route -- the same admin HTTPS listener
// and trust establishment /v1/ca/bootstrap already uses, with a POST body
// instead of a GET.
type JoinHTTPClientOptions struct {
	// ServerURL is the base URL of an admitted member's admin HTTPS server
	// (e.g. "https://10.0.0.2:8443"). JoinHTTPPath is appended to it.
	ServerURL string

	// SPKIPin is the hex SHA-256 SPKI pin of that server's certificate.
	// Empty selects Direct mode: the system trust store verifies the
	// server, exactly as truststrap's DirectBootstrapper does for the
	// anchor fetch.
	SPKIPin string

	// Token is the join-admission secret. Empty submits the CSR into the
	// signing member's replicated approval queue instead (see JoinCSRHTTP).
	Token string

	// ReplicaID is this node's own Raft replica ID, carried so the signing
	// member can publish a pre-membership feature advertisement for it (see
	// FeatureAdvertiser). Zero skips advertising.
	ReplicaID uint64

	// Features names the cluster features this node's binary implements
	// (featuregate.SupportedNames()). The signing member filters this to
	// names it knows before advertising anything.
	Features []string

	// RecordActivated, when set, receives the cluster's activated features
	// from a successful reply (JoinResponse.Activated) before the leaf is
	// returned; an error it returns fails the join. Join records them in
	// the joiner's activation ledger before it persists any material.
	RecordActivated func(activated []string) error

	// Timeout bounds the request. Zero uses DefaultTimeout.
	Timeout time.Duration
}

func (o *JoinHTTPClientOptions) timeout() time.Duration {
	if o.Timeout <= 0 {
		return DefaultTimeout
	}
	return o.Timeout
}

// JoinCSRHTTP submits csrDER to an admitted member's SPKI/Direct join route
// and returns the signed leaf. It is the HTTPS counterpart of JoinCSR (the
// Noise_NK transport): same JoinRequest/JoinResponse wire contract, same
// HandleJoinRequest core on the server side, a plain HTTPS POST instead of
// a Noise-encrypted exchange. Trust in the server is established exactly as
// the anchor fetch establishes it for this method (SPKI pin, or the system
// trust store for Direct) -- never skipped.
func JoinCSRHTTP(ctx context.Context, opts *JoinHTTPClientOptions, csrDER []byte, nodeURI string) ([]byte, error) {
	client, err := buildJoinHTTPClient(opts)
	if err != nil {
		return nil, err
	}
	defer client.CloseIdleConnections()

	// The member's release first: a member outside the joiner's set never
	// receives the token.
	if err := checkMemberReleaseHTTP(ctx, client, opts.ServerURL); err != nil {
		return nil, err
	}

	req := JoinRequest{Token: opts.Token, CSRDER: csrDER, NodeURI: nodeURI, ReplicaID: opts.ReplicaID, Features: opts.Features, ReleaseVersion: joinerRelease()}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, &FetchError{Method: "join-http", Err: err}
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, opts.ServerURL+JoinHTTPPath, bytes.NewReader(body))
	if err != nil {
		return nil, &FetchError{Method: "join-http", Err: err}
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(httpReq) // #nosec G704 -- ServerURL is operator-configured, not user input
	if err != nil {
		if werr := joinWireVersionError(err, nil); werr != nil {
			return nil, &FetchError{Method: "join-http", Err: werr}
		}
		return nil, &FetchError{Method: "join-http", Err: err}
	}
	defer resp.Body.Close()
	if werr := joinWireVersionError(nil, resp); werr != nil {
		return nil, &FetchError{Method: "join-http", Err: werr}
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, &FetchError{Method: "join-http", Err: errJoinRateLimited}
	}

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, joinHTTPMaxResponseSize))
	if err != nil {
		return nil, &FetchError{Method: "join-http", Err: err}
	}

	var jr JoinResponse
	if err := json.Unmarshal(respBody, &jr); err != nil {
		return nil, &FetchError{Method: "join-http", Err: err}
	}
	if jr.Error != "" {
		return nil, joinRefusal(&jr)
	}
	if jr.Pending {
		return nil, &JoinPendingError{RequestID: jr.RequestID}
	}
	if opts.RecordActivated != nil {
		if err := opts.RecordActivated(jr.Activated); err != nil {
			return nil, err
		}
	}
	return jr.CertPEM, nil
}

// checkMemberReleaseHTTP reads the member's JoinHello from
// JoinReleaseHTTPPath over the pinned enrolment client and checks it
// (checkMemberRelease). A member that negotiates no enrolment protocol is
// refused with the typed wire-version error; one that answers with no
// release (any status but 200) announced none.
func checkMemberReleaseHTTP(ctx context.Context, client *http.Client, serverURL string) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, serverURL+JoinReleaseHTTPPath, nil)
	if err != nil {
		return &FetchError{Method: "join-http", Err: err}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		if werr := joinWireVersionError(err, nil); werr != nil {
			return &FetchError{Method: "join-http", Err: werr}
		}
		return &FetchError{Method: "join-http", Err: err}
	}
	defer resp.Body.Close()
	if werr := joinWireVersionError(nil, resp); werr != nil {
		return &FetchError{Method: "join-http", Err: werr}
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		// The member's join rate limit, not its release: no gap to report.
		return &FetchError{Method: "join-http", Err: errJoinRateLimited}
	}
	if resp.StatusCode != http.StatusOK {
		return checkMemberRelease("")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, joinHTTPMaxResponseSize))
	if err != nil {
		return &FetchError{Method: "join-http", Err: err}
	}
	return checkMemberHello(body)
}

// buildJoinHTTPClient builds an *http.Client trusting opts.ServerURL exactly
// as the matching anchor-fetch method would: SPKI-pinned when opts.SPKIPin
// is set, the system trust store (Direct) otherwise. Either way a member that
// cannot speak TLS 1.3 is refused.
func buildJoinHTTPClient(opts *JoinHTTPClientOptions) (*http.Client, error) {
	proxy := http.ProxyFromEnvironment
	// Direct: crypto/tls verifies the chain against the system trust store,
	// and there is nothing to add to it.
	verifyPin := func(tls.ConnectionState) error { return nil }
	if opts.SPKIPin != "" {
		// Only the pin check is taken from it: its version floor is TLS 1.2,
		// and go-qrdb dials with TLS 1.3 alone.
		pinned, err := spkipin.NewPinnedTLSConfig(opts.SPKIPin)
		if err != nil {
			return nil, &FetchError{Method: "join-http", Err: err}
		}
		verifyPin, proxy = pinned.VerifyConnection, nil
	}
	tlsConfig, err := tlsconfig.Client(tlsconfig.ClientOptions{
		// The joiner offers the enrolment wire versions only (Protocols): a
		// member that speaks none of them refuses the handshake, and no
		// h2/http/1.1 fallback is offered (ruling 1354). A transport with its
		// own TLSClientConfig adds no h2 of its own.
		NextProtos:            joinNextProtos(),
		SkipChainVerification: opts.SPKIPin != "",
		// Offering is not enough: a member with ALPN disabled completes the
		// handshake with no protocol selected, and its legacy route could
		// consume the token. The handshake fails, before the CSR and token
		// are sent, unless the member selected an enrolment protocol.
		VerifyConnection: func(cs tls.ConnectionState) error {
			if err := verifyPin(cs); err != nil {
				return err
			}
			if !slices.Contains(Protocols, cs.NegotiatedProtocol) {
				return errNoEnrolmentProtocol
			}
			return nil
		},
	})
	if err != nil {
		return nil, &FetchError{Method: "join-http", Err: err}
	}
	return &http.Client{
		Timeout:   opts.timeout(),
		Transport: &http.Transport{TLSClientConfig: tlsConfig, Proxy: proxy},
	}, nil
}

// joinWireVersionError returns the typed refusal of a join exchange that
// shares no enrolment wire version with the member: err is the transport
// error of a handshake the member ended with the no_application_protocol
// alert (120), or resp is the member's 426 naming its own wire versions and
// release. It returns nil for any other outcome.
// errNoEnrolmentProtocol fails the joiner's handshake with a member that
// selected none of Protocols; joinWireVersionError reports it as a
// *clusterkeys.WireVersionError.
var errNoEnrolmentProtocol = errors.New("clusterenroll: the member selected no enrolment protocol")

// errJoinRateLimited is the member's 429 to a joiner's release read or join:
// the source is over the join route's per-source rate or locked out.
var errJoinRateLimited = errors.New("clusterenroll: the member refused the request: too many join attempts")

func joinWireVersionError(err error, resp *http.Response) error {
	werr := &clusterkeys.WireVersionError{
		Channel: ProtocolChannel,
		Local:   joinerRelease(),
		Offered: slices.Clone(Protocols),
	}
	switch {
	case err != nil:
		// crypto/tls reports a received alert by its message, not as a
		// tls.AlertError (that type is QUIC's).
		var alert tls.AlertError
		if errors.Is(err, errNoEnrolmentProtocol) ||
			(errors.As(err, &alert) && alert == tls.AlertError(120)) ||
			strings.Contains(err.Error(), "no application protocol") {
			return werr
		}
		return nil
	case resp != nil && resp.StatusCode == http.StatusUpgradeRequired:
		var refusal struct {
			Protocols      []string `json:"protocols"`
			ReleaseVersion string   `json:"release_version"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, joinHTTPMaxResponseSize)).Decode(&refusal)
		werr.Peer = refusal.ReleaseVersion
		werr.PeerProtocols = refusal.Protocols
		return werr
	}
	return nil
}
