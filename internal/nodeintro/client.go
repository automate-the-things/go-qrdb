// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package nodeintro

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// requestTimeout bounds one request to one node. It exceeds membershipTimeout,
// so a node that cannot decide says so before its caller gives up.
const requestTimeout = 10 * time.Second

// StatusError is a refusal by the node that was asked.
type StatusError struct {
	// Status is the HTTP status of the answer.
	Status int
	// Reason is the node's own words, empty when it gave none.
	Reason string
}

// Error names the status and the reason.
func (e *StatusError) Error() string {
	msg := "nodeintro: refused with status " + strconv.Itoa(e.Status)
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

// WireVersionError reports a node that shares no wire version of the service
// with this one.
type WireVersionError struct {
	// Local and Peer are the releases of this node and of the one asked.
	Local, Peer string
	// Protocols are the wire versions the node asked speaks.
	Protocols []string
	// A node whose TLS handshake selected none of this node's wire versions
	// has said neither: Peer and Protocols are then empty.
}

// Error names both releases and the versions the peer speaks.
func (e *WireVersionError) Error() string {
	if e.Peer == "" && len(e.Protocols) == 0 {
		return fmt.Sprintf("nodeintro: no wire version in common: this release %q speaks %s, and the node asked selected none of them",
			e.Local, strings.Join(Protocols, ", "))
	}
	return fmt.Sprintf("nodeintro: no wire version in common: this release %q speaks %s, release %q speaks %s",
		e.Local, strings.Join(Protocols, ", "), e.Peer, strings.Join(e.Protocols, ", "))
}

// Client asks other nodes, presenting this node's certificate.
type Client struct {
	http *http.Client
}

// errNoServerCertificate refuses a connection on which no server certificate
// was verified.
var errNoServerCertificate = errors.New("nodeintro: the server presented no certificate")

// errNotHTTPS refuses an address whose scheme carries no certificate: who the
// peer is, and that this node is who it says, is settled by TLS alone.
var errNotHTTPS = errors.New("nodeintro: a node is asked over https only, not over")

// errNoWireVersion fails the handshake with a node that selected none of
// Protocols; connectError reports it as a *WireVersionError.
var errNoWireVersion = errors.New("nodeintro: the node selected no wire version of the service")

// errNoDecision refuses an answer that does not say what was asked: a missing
// decision is not a "no".
var errNoDecision = errors.New("nodeintro: the answer carries no decision")

// NewClient returns a client that presents identity and accepts only a node of
// the same cluster: a server whose certificate chains to roots, the cluster
// authority, and names a node of the trust domain identity names. With an
// identity that names no node it accepts no server. It offers Protocols in the
// handshake, which fails, before anything is sent, with a server that selects
// none of them.
func NewClient(identity tls.Certificate, roots *x509.CertPool) *Client {
	trustDomain, identityErr := trustDomainOf(identity)
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			// Presented whatever issuers the member names: a listener
			// names only its static client CAs, and verifies a node's
			// certificate against the cluster CA all the same.
			GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				return &identity, nil
			},
			RootCAs:    roots,
			NextProtos: slices.Clone(Protocols),
			VerifyConnection: func(cs tls.ConnectionState) error {
				if identityErr != nil {
					return fmt.Errorf("nodeintro: this node's certificate: %w", identityErr)
				}
				if len(cs.PeerCertificates) == 0 {
					return errNoServerCertificate
				}
				if _, err := spiffe.NodeFromCert(cs.PeerCertificates[0], trustDomain); err != nil {
					return fmt.Errorf("nodeintro: the server's certificate: %w", err)
				}
				// A server without ALPN completes the handshake with no
				// protocol selected.
				if !negotiated(cs.NegotiatedProtocol) {
					return errNoWireVersion
				}
				return nil
			},
		},
		// One request in minutes: a kept connection would only outlive a
		// restart of the node behind it.
		DisableKeepAlives: true,
	}
	return &Client{http: &http.Client{
		Transport: transport,
		Timeout:   requestTimeout,
		// An answer is the asked node's own or none.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// trustDomainOf returns the trust domain of the node that identity names.
func trustDomainOf(identity tls.Certificate) (string, error) {
	leaf := identity.Leaf
	if leaf == nil {
		if len(identity.Certificate) == 0 {
			return "", spiffe.ErrNoNodeSPIFFEID
		}
		var err error
		if leaf, err = x509.ParseCertificate(identity.Certificate[0]); err != nil {
			return "", err
		}
	}
	node, err := spiffe.NodeFromCert(leaf, "")
	return node.TrustDomain, err
}

// Formation asks the node at baseURL whether it is in a cluster. An error is
// no answer: it must not be taken as a "no".
func (c *Client) Formation(ctx context.Context, baseURL string) (FormationAnswer, error) {
	var answer struct {
		InCluster      *bool  `json:"in_cluster"`
		ReleaseVersion string `json:"release_version"`
	}
	if err := c.do(ctx, http.MethodGet, baseURL+FormationPath, nil, &answer); err != nil {
		return FormationAnswer{}, err
	}
	if answer.InCluster == nil {
		return FormationAnswer{}, errNoDecision
	}
	return FormationAnswer{InCluster: *answer.InCluster, ReleaseVersion: answer.ReleaseVersion}, nil
}

// Introduce introduces this node to the member at baseURL. A *StatusError with
// status 403 is the cluster's decision; any other error leaves it open.
func (c *Client) Introduce(ctx context.Context, baseURL string, in Introduction) (IntroductionAnswer, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return IntroductionAnswer{}, fmt.Errorf("nodeintro: encode the introduction: %w", err)
	}
	var answer struct {
		Member *bool `json:"member"`
	}
	if err := c.do(ctx, http.MethodPost, baseURL+IntroductionPath, body, &answer); err != nil {
		return IntroductionAnswer{}, err
	}
	if answer.Member == nil {
		return IntroductionAnswer{}, errNoDecision
	}
	return IntroductionAnswer{Member: *answer.Member}, nil
}

// do sends one request and decodes its answer into out.
func (c *Client) do(ctx context.Context, method, url string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("nodeintro: build the request: %w", err)
	}
	if req.URL.Scheme != "https" {
		return fmt.Errorf("%w: %q", errNotHTTPS, req.URL.Scheme)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return connectError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return fmt.Errorf("nodeintro: read the answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return refusalError(resp.StatusCode, data)
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("nodeintro: decode the answer: %w", err)
	}
	return nil
}

// connectError is the error of a request that got no answer. A handshake that
// selected no wire version, or that the node ended because it speaks none of
// those offered, is a *WireVersionError.
func connectError(err error) error {
	// crypto/tls reports a received alert by its message, not as a
	// tls.AlertError (that type is QUIC's).
	if errors.Is(err, errNoWireVersion) || strings.Contains(err.Error(), "no application protocol") {
		return &WireVersionError{Local: release.Version()}
	}
	return fmt.Errorf("nodeintro: %w", err)
}

// refusalError is the typed error of a refusal: a release gap and a wire
// version that is not shared name both releases.
func refusalError(status int, data []byte) error {
	var r refusal
	// A body that is no refusal of this service leaves r empty, and the
	// status then speaks alone.
	_ = json.Unmarshal(data, &r)
	switch {
	case status == http.StatusConflict && r.ReleaseVersion != "":
		return &release.GapError{Channel: channel, Local: release.Version(), Peer: r.ReleaseVersion}
	case status == http.StatusUpgradeRequired:
		return &WireVersionError{Local: release.Version(), Peer: r.ReleaseVersion, Protocols: r.Protocols}
	default:
		return &StatusError{Status: status, Reason: r.Error}
	}
}
