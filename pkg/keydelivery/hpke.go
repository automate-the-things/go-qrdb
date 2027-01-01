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

package keydelivery

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"slices"
	"time"

	"github.com/jeremyhahn/go-enclave"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// infoDomain is the HPKE info domain-separation prefix. Bumping it breaks
// cross-version compatibility intentionally.
const infoDomain = "qrdb/keydelivery/v2"

// ErrUnsupportedKey indicates that no key can be used for a delivery: Seal was
// offered no key of a suite this node admits, or an offer that names one suite
// twice, or NewReceiver was given a key of no such suite, or two keys of one.
var ErrUnsupportedKey = errors.New("keydelivery: no key of an admitted suite")

// ErrSuiteNotOffered indicates an envelope sealed under a suite the receiving
// node did not offer.
var ErrSuiteNotOffered = errors.New("keydelivery: envelope suite was not offered by this node")

// OfferedKey is one public key a recipient node offers for key delivery, under
// the name of its suite.
type OfferedKey struct {
	// Suite is the registered suite name (SuiteNames).
	Suite string
	// PublicKey is the suite's encoding of the recipient's public key.
	PublicKey []byte
}

// sealInfo builds the canonical, unambiguous HPKE `info` binding the full
// delivery context — the chosen suite, the recipient's offer, the sender's
// announced release, Meta, and the per-delivery Nonce and IssuedAt. Because
// Open re-derives this from the received envelope, ANY tampering with a bound
// field (including the suite, the offer, the release and the freshness/replay
// fields) makes decryption fail, so the otherwise-plaintext envelope metadata
// is authenticated without a signature. Every variable-length field is
// length-prefixed and the offer also carries its count, so no two distinct
// contexts can collide.
func sealInfo(suite string, offer []string, meta Meta, releaseVersion string, nonce []byte, issuedAt time.Time) []byte {
	var b []byte
	b = appendLP(b, []byte(infoDomain))
	b = appendLP(b, []byte(suite))
	b = appendU64(b, uint64(len(offer)))
	for _, name := range offer {
		b = appendLP(b, []byte(name))
	}
	b = appendLP(b, []byte(releaseVersion))
	b = appendLP(b, []byte(meta.TenantID))
	b = appendLP(b, []byte(meta.Database))
	b = appendU64(b, meta.ShardID)
	b = appendU64(b, meta.ReplicaID)
	b = appendLP(b, []byte(meta.TargetNodeID))
	b = appendLP(b, []byte(meta.Mode))
	b = appendLP(b, nonce)
	b = appendU64(b, uint64(issuedAt.UTC().UnixNano()))
	return b
}

// appendLP appends a length-prefixed (uint32 big-endian) byte field.
func appendLP(dst, field []byte) []byte {
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(len(field)))
	dst = append(dst, l[:]...)
	return append(dst, field...)
}

// appendU64 appends a big-endian uint64.
func appendU64(dst []byte, v uint64) []byte {
	var u [8]byte
	binary.BigEndian.PutUint64(u[:], v)
	return append(dst, u[:]...)
}

// Seal HPKE-seals plaintext to a recipient node, returning a fresh Envelope
// bound to meta. offer is the recipient's offered keys in its order; the first
// one of a suite this node admits is used, and with none Seal refuses with
// ErrUnsupportedKey. An offer that names one suite twice is refused the same
// way, whatever its first name is: no Receiver makes such an offer, so none
// could open the envelope. The envelope names the chosen suite and the whole
// offer. The caller owns plaintext and should wipe it after Seal returns; Seal
// does not retain it.
func Seal(offer []OfferedKey, meta Meta, plaintext []byte) (*Envelope, error) {
	if len(offer) == 0 {
		return nil, ErrNilRecipientKey
	}
	if len(plaintext) == 0 {
		return nil, ErrEmptyPlaintext
	}
	if err := meta.validate(); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(offer))
	for _, o := range offer {
		if slices.Contains(names, o.Suite) {
			return nil, ErrUnsupportedKey
		}
		names = append(names, o.Suite)
	}
	suite, publicKey, err := chooseSuite(offer)
	if err != nil {
		return nil, err
	}

	nonce := make([]byte, nonceLen)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	issuedAt := time.Now().UTC()

	rel := release.Version()
	info := sealInfo(suite.Name(), names, meta, rel, nonce, issuedAt)
	payload, err := suite.Seal(publicKey, info, plaintext)
	if err != nil {
		return nil, err
	}
	return &Envelope{
		Meta:           meta,
		Suite:          suite.Name(),
		Offer:          names,
		Payload:        payload,
		Nonce:          nonce,
		IssuedAt:       issuedAt,
		ReleaseVersion: rel,
	}, nil
}

// chooseSuite returns the first offered suite this node admits and the key
// offered for it. A name this build does not know, or one FIPS mode refuses,
// is passed over. Only the name decides: a key of the chosen suite that cannot
// be used is an error of Seal, never a reason to take the next offered suite.
func chooseSuite(offer []OfferedKey) (*Suite, []byte, error) {
	for _, o := range offer {
		if suite, err := LookupSuite(o.Suite); err == nil {
			return suite, o.PublicKey, nil
		}
	}
	return nil, nil, ErrUnsupportedKey
}

// Receiver opens delivery envelopes addressed to one node, enforcing target
// match, a freshness window, and replay defense around HPKE decryption.
type Receiver struct {
	offer  []string             // the suites this node offers, in its order
	decs   map[string]Decrypter // the decrypter of each offered suite
	nodeID string
	guard  *ReplayGuard
	ttl    time.Duration
	now    func() time.Time
}

// ReceiverOption configures a Receiver.
type ReceiverOption func(*Receiver)

// WithTTL overrides the freshness window (default DefaultTTL).
func WithTTL(ttl time.Duration) ReceiverOption {
	return func(r *Receiver) {
		if ttl > 0 {
			r.ttl = ttl
		}
	}
}

// WithReplayGuard supplies a shared replay guard. By default each Receiver owns
// a guard with retention equal to its TTL.
func WithReplayGuard(g *ReplayGuard) ReceiverOption {
	return func(r *Receiver) {
		if g != nil {
			r.guard = g
		}
	}
}

// WithClock sets the time source of the freshness window and of the default
// replay guard the Receiver owns, so a composer's clock seam decides whether an
// envelope is fresh. A nil clock keeps the wall clock. A guard supplied with
// WithReplayGuard keeps its own clock.
func WithClock(c clock.Clock) ReceiverOption {
	return func(r *Receiver) {
		if c != nil {
			r.now = c.Now
		}
	}
}

// suiteOf returns the admitted suite whose KEM dec holds a key of. Each
// registered suite has its own KEM, so the KEM names the suite.
func suiteOf(dec Decrypter) (*Suite, error) {
	for _, name := range SuiteNames() {
		if suites[name].kem.ID() == dec.KEM().ID() {
			return LookupSuite(name)
		}
	}
	return nil, ErrUnsupportedKey
}

// NewReceiver builds a Receiver bound to this node's HPKE decrypters and its
// NodeID. decs holds one decrypter for each suite the node offers, in the order
// it offers them: a software key converted with PrivateKeyFor, or a device-held
// one built with NewDecrypter, which opens envelopes without the private key
// ever being in this process. A decrypter of no admitted suite, and a second
// one of the same suite, is refused with ErrUnsupportedKey.
func NewReceiver(decs []Decrypter, nodeID string, opts ...ReceiverOption) (*Receiver, error) {
	if len(decs) == 0 || slices.Contains(decs, nil) {
		return nil, ErrNilRecipientKey
	}
	if nodeID == "" {
		return nil, ErrInvalidMeta
	}
	r := &Receiver{
		decs:   make(map[string]Decrypter, len(decs)),
		nodeID: nodeID,
		ttl:    DefaultTTL,
		now:    time.Now,
	}
	for _, dec := range decs {
		suite, err := suiteOf(dec)
		if err != nil {
			return nil, errors.Join(ErrUnsupportedKey, err)
		}
		if _, dup := r.decs[suite.Name()]; dup {
			return nil, ErrUnsupportedKey
		}
		r.offer = append(r.offer, suite.Name())
		r.decs[suite.Name()] = dec
	}
	for _, opt := range opts {
		opt(r)
	}
	if r.guard == nil {
		r.guard = NewReplayGuard(r.ttl)
		r.guard.now = r.now
	}
	return r, nil
}

// Open verifies and decrypts an envelope addressed to this node. On success it
// returns the plaintext (raw root key for system-managed, sealed portable blob
// for self-managed); the caller owns and must wipe it. All failures are typed;
// a decryption failure is opaque (no padding/oracle distinction), and an
// envelope whose offer is not the one this node makes is such a failure: a
// peer that shortened the offer on its way to the sender gains nothing.
func (r *Receiver) Open(env *Envelope) ([]byte, error) {
	if env == nil || env.Suite == "" || len(env.Offer) == 0 || len(env.Payload) == 0 || len(env.Nonce) != nonceLen || env.IssuedAt.IsZero() {
		return nil, ErrMalformedEnvelope
	}
	if err := env.validate(); err != nil {
		return nil, err
	}
	if env.TargetNodeID != r.nodeID {
		return nil, ErrWrongTarget
	}

	now := r.now().UTC()
	issued := env.IssuedAt.UTC()
	if issued.After(now.Add(maxClockSkew)) || issued.Before(now.Add(-r.ttl)) {
		return nil, ErrExpired
	}
	dec, offered := r.decs[env.Suite]
	if !offered {
		return nil, ErrSuiteNotOffered
	}
	suite, err := LookupSuite(env.Suite)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(env.Offer, r.offer) {
		return nil, ErrDecrypt
	}
	info := sealInfo(env.Suite, env.Offer, env.Meta, env.ReleaseVersion, env.Nonce, env.IssuedAt)
	plaintext, err := suite.Open(dec, info, env.Payload)
	if err != nil {
		return nil, ErrDecrypt
	}

	// Record the nonce only AFTER a successful decryption. Recording before
	// would let an attacker pollute the guard with junk-payload envelopes
	// (each pinned for the full TTL) — a cheap memory-amplification DoS. A
	// legitimate replay still decrypts identically here and then trips the
	// guard; its re-decrypted plaintext is wiped before returning.
	if r.guard.observe(env.Nonce) {
		enclave.Wipe(plaintext)
		return nil, ErrReplay
	}
	return plaintext, nil
}
