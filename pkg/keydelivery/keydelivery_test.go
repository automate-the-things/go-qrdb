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
	"bytes"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hpke"
	"crypto/rand"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

func mustP256(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate P-256: %v", err)
	}
	return k
}

func goodMeta() Meta {
	return Meta{
		TenantID:     "acme",
		Database:     "ledger",
		ShardID:      42,
		ReplicaID:    3,
		TargetNodeID: "node-b",
		Mode:         ModeSelfManaged,
	}
}

// softwareDecrypter converts priv to the Decrypter of its curve's suite: the
// software default a node's own key file yields.
func softwareDecrypter(t *testing.T, priv *ecdsa.PrivateKey) Decrypter {
	t.Helper()
	name, _, err := RecipientFromPublicKey(&priv.PublicKey)
	if err != nil {
		t.Fatalf("RecipientFromPublicKey: %v", err)
	}
	dec, err := PrivateKeyFor(name, priv)
	if err != nil {
		t.Fatalf("PrivateKeyFor: %v", err)
	}
	return dec
}

// offerOf is the offer of a node that publishes a key for each of pubs.
func offerOf(t *testing.T, pubs ...*ecdsa.PublicKey) []OfferedKey {
	t.Helper()
	offer := make([]OfferedKey, len(pubs))
	for i, pub := range pubs {
		name, raw, err := RecipientFromPublicKey(pub)
		if err != nil {
			t.Fatalf("RecipientFromPublicKey: %v", err)
		}
		offer[i] = OfferedKey{Suite: name, PublicKey: raw}
	}
	return offer
}

// mustP384 generates a P-384 key, the second suite of a two-suite offer.
func mustP384(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatalf("generate P-384: %v", err)
	}
	return k
}

// newReceiver builds a Receiver for priv/nodeID and pins its clock to now.
func newReceiver(t *testing.T, priv *ecdsa.PrivateKey, nodeID string, now time.Time, opts ...ReceiverOption) *Receiver {
	t.Helper()
	r, err := NewReceiver([]Decrypter{softwareDecrypter(t, priv)}, nodeID, opts...)
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	r.now = func() time.Time { return now }
	return r
}

func TestSealOpen_RoundTrip(t *testing.T) {
	for _, mode := range []Mode{ModeSelfManaged} {
		t.Run(string(mode), func(t *testing.T) {
			recip := mustP256(t)
			meta := goodMeta()
			meta.Mode = mode
			secret := []byte("32-byte-sealed-blob-placeholder!")

			env, err := Seal(offerOf(t, &recip.PublicKey), meta, secret)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if len(env.Payload) <= len(secret) {
				t.Fatalf("payload should include encapsulated key, got %d bytes", len(env.Payload))
			}
			if bytes.Contains(env.Payload, secret) {
				t.Fatal("plaintext key must not appear in payload")
			}

			r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt)
			got, err := r.Open(env)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if !bytes.Equal(got, secret) {
				t.Fatalf("round-trip mismatch: %q", got)
			}
		})
	}
}

func TestSealOpen_JSONWireRoundTrip(t *testing.T) {
	recip := mustP256(t)
	meta := goodMeta()
	secret := []byte("another-32-byte-tenant-root-key!")

	env, err := Seal(offerOf(t, &recip.PublicKey), meta, secret)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	// Simulate transport over the cluster-peer HTTPS endpoint.
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var wire Envelope
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt)
	got, err := r.Open(&wire)
	if err != nil {
		t.Fatalf("Open after JSON round-trip: %v", err)
	}
	if !bytes.Equal(got, secret) {
		t.Fatal("JSON wire round-trip corrupted the key")
	}
}

func TestOpen_WrongRecipientKey(t *testing.T) {
	recip := mustP256(t)
	attacker := mustP256(t)
	meta := goodMeta()

	env, err := Seal(offerOf(t, &recip.PublicKey), meta, []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	// Attacker holds a different private key but the correct NodeID.
	r := newReceiver(t, attacker, meta.TargetNodeID, env.IssuedAt)
	if _, err := r.Open(env); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("wrong recipient key: expected ErrDecrypt, got %v", err)
	}
}

func TestOpen_TamperedContextFailsClosed(t *testing.T) {
	recip := mustP256(t)
	secret := []byte("secret-key-material-bytes-32byte")

	tests := []struct {
		name    string
		tamper  func(*Envelope)
		wantErr error
	}{
		{"tenant", func(e *Envelope) { e.TenantID = "evil" }, ErrDecrypt},
		{"database", func(e *Envelope) { e.Database = "other" }, ErrDecrypt},
		{"shard", func(e *Envelope) { e.ShardID = 99 }, ErrDecrypt},
		{"replica", func(e *Envelope) { e.ReplicaID = 99 }, ErrDecrypt},
		{"nonce", func(e *Envelope) { e.Nonce[0] ^= 0xFF }, ErrDecrypt},
		{"payload", func(e *Envelope) { e.Payload[len(e.Payload)-1] ^= 0xFF }, ErrDecrypt},
		{"target-node", func(e *Envelope) { e.TargetNodeID = "node-z" }, ErrWrongTarget},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			meta := goodMeta()
			env, err := Seal(offerOf(t, &recip.PublicKey), meta, secret)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			tc.tamper(env)
			r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt)
			if _, err := r.Open(env); !errors.Is(err, tc.wantErr) {
				t.Fatalf("tamper %s: expected %v, got %v", tc.name, tc.wantErr, err)
			}
		})
	}
}

func TestOpen_TamperedIssuedAtWithinWindow(t *testing.T) {
	recip := mustP256(t)
	meta := goodMeta()
	env, err := Seal(offerOf(t, &recip.PublicKey), meta, []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	// Shift IssuedAt by 1s — still inside the freshness window, so the TTL
	// gate passes, but the HPKE info no longer matches → fails closed.
	r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt)
	env.IssuedAt = env.IssuedAt.Add(time.Second)
	if _, err := r.Open(env); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("tampered IssuedAt: expected ErrDecrypt, got %v", err)
	}
}

// TestSeal_AnnouncesTheRelease pins that a sealed envelope carries the
// sender's release (pkg/release.Version), the version the receiving
// transport checks for adjacency (SPEC rolling upgrades, clause (2)).
func TestSeal_AnnouncesTheRelease(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	recip := mustP256(t)
	env, err := Seal(offerOf(t, &recip.PublicKey), goodMeta(), []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if env.ReleaseVersion != release.Version() {
		t.Fatalf("ReleaseVersion = %q, want %q", env.ReleaseVersion, release.Version())
	}
}

// TestOpen_RewrittenReleaseFailsDecrypt pins that the announced release is
// bound into the HPKE info: a peer that rewrites it makes Open fail closed.
func TestOpen_RewrittenReleaseFailsDecrypt(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	recip := mustP256(t)
	meta := goodMeta()
	env, err := Seal(offerOf(t, &recip.PublicKey), meta, []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt)
	env.ReleaseVersion = "0.60.0-alpha"
	if _, err := r.Open(env); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("rewritten release: expected ErrDecrypt, got %v", err)
	}
}

func TestOpen_Replay(t *testing.T) {
	recip := mustP256(t)
	meta := goodMeta()
	env, err := Seal(offerOf(t, &recip.PublicKey), meta, []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt)
	if _, err := r.Open(env); err != nil {
		t.Fatalf("first Open: %v", err)
	}
	if _, err := r.Open(env); !errors.Is(err, ErrReplay) {
		t.Fatalf("replay: expected ErrReplay, got %v", err)
	}
}

func TestOpen_FreshnessWindow(t *testing.T) {
	recip := mustP256(t)
	meta := goodMeta()
	env, err := Seal(offerOf(t, &recip.PublicKey), meta, []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	t.Run("expired", func(t *testing.T) {
		r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt.Add(DefaultTTL+time.Minute))
		if _, err := r.Open(env); !errors.Is(err, ErrExpired) {
			t.Fatalf("expected ErrExpired, got %v", err)
		}
	})
	t.Run("future-beyond-skew", func(t *testing.T) {
		r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt.Add(-2*time.Minute))
		if _, err := r.Open(env); !errors.Is(err, ErrExpired) {
			t.Fatalf("expected ErrExpired, got %v", err)
		}
	})
	t.Run("within-skew", func(t *testing.T) {
		// Issued 10s "in the future" relative to receiver — inside skew.
		r := newReceiver(t, recip, meta.TargetNodeID, env.IssuedAt.Add(-10*time.Second))
		if _, err := r.Open(env); err != nil {
			t.Fatalf("within skew should open: %v", err)
		}
	})
}

func TestSeal_InputValidation(t *testing.T) {
	recip := mustP256(t)
	good := goodMeta()
	secret := []byte("secret-key-material-bytes-32byte")

	if _, err := Seal(nil, good, secret); !errors.Is(err, ErrNilRecipientKey) {
		t.Fatalf("nil key: %v", err)
	}
	if _, err := Seal(offerOf(t, &recip.PublicKey), good, nil); !errors.Is(err, ErrEmptyPlaintext) {
		t.Fatalf("empty plaintext: %v", err)
	}
	bad := good
	bad.TenantID = ""
	if _, err := Seal(offerOf(t, &recip.PublicKey), bad, secret); !errors.Is(err, ErrInvalidMeta) {
		t.Fatalf("missing tenant: %v", err)
	}
	badMode := good
	badMode.Mode = "bogus"
	if _, err := Seal(offerOf(t, &recip.PublicKey), badMode, secret); !errors.Is(err, ErrInvalidMode) {
		t.Fatalf("bad mode: %v", err)
	}
}

func TestMeta_ValidateBranches(t *testing.T) {
	base := goodMeta()
	mut := func(f func(*Meta)) Meta { m := base; f(&m); return m }
	cases := []struct {
		name string
		meta Meta
		want error
	}{
		{"ok", base, nil},
		{"no-tenant", mut(func(m *Meta) { m.TenantID = "" }), ErrInvalidMeta},
		{"no-db", mut(func(m *Meta) { m.Database = "" }), ErrInvalidMeta},
		{"no-shard", mut(func(m *Meta) { m.ShardID = 0 }), ErrInvalidMeta},
		{"no-replica", mut(func(m *Meta) { m.ReplicaID = 0 }), ErrInvalidMeta},
		{"no-target", mut(func(m *Meta) { m.TargetNodeID = "" }), ErrInvalidMeta},
		{"bad-mode", mut(func(m *Meta) { m.Mode = "x" }), ErrInvalidMode},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.meta.validate()
			if tc.want == nil && err != nil {
				t.Fatalf("expected valid, got %v", err)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}
}

func TestNewReceiver_Validation(t *testing.T) {
	if _, err := NewReceiver(nil, "node-a"); !errors.Is(err, ErrNilRecipientKey) {
		t.Fatalf("nil decrypter: %v", err)
	}
	if _, err := NewReceiver([]Decrypter{softwareDecrypter(t, mustP256(t))}, ""); !errors.Is(err, ErrInvalidMeta) {
		t.Fatalf("empty nodeID: %v", err)
	}
	p256 := softwareDecrypter(t, mustP256(t))
	if _, err := NewReceiver([]Decrypter{p256, nil}, "node-a"); !errors.Is(err, ErrNilRecipientKey) {
		t.Fatalf("a nil decrypter in the list: %v", err)
	}
	if _, err := NewReceiver([]Decrypter{p256, softwareDecrypter(t, mustP256(t))}, "node-a"); !errors.Is(err, ErrUnsupportedKey) {
		t.Fatalf("two keys of one suite: %v", err)
	}
	p521, err := hpke.DHKEM(ecdh.P521()).GenerateKey()
	if err != nil {
		t.Fatalf("generate DHKEM(P-521): %v", err)
	}
	if _, err := NewReceiver([]Decrypter{p521}, "node-a"); !errors.Is(err, ErrUnsupportedKey) {
		t.Fatalf("a key of no registered suite: %v", err)
	}
}

// TestNewReceiver_FIPSModeRefusesX25519 proves a node in FIPS mode cannot offer
// a suite that is not approved.
func TestNewReceiver_FIPSModeRefusesX25519(t *testing.T) {
	if requireRefusedInFIPSMode(t, KEMX25519) {
		return
	}
	dec, err := suites[KEMX25519].GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	withFIPSMode(t, true)
	var notApproved *SuiteNotApprovedError
	_, err = NewReceiver([]Decrypter{dec}, "node-a")
	if !errors.Is(err, ErrUnsupportedKey) || !errors.As(err, &notApproved) {
		t.Fatalf("X25519 in FIPS mode = %v, want ErrUnsupportedKey with SuiteNotApprovedError", err)
	}
}

// TestSeal_ChoosesTheFirstAdmittedSuite: the recipient's order decides, a name
// this build does not know or does not admit is passed over, and an offer with
// no admitted suite is refused with nothing sealed.
func TestSeal_ChoosesTheFirstAdmittedSuite(t *testing.T) {
	withFIPSMode(t, true)
	secret := []byte("secret-key-material-bytes-32byte")
	unknown := OfferedKey{Suite: "of-a-later-build", PublicKey: []byte{1}}
	refused := OfferedKey{Suite: KEMX25519, PublicKey: []byte{1}}
	p256 := offerOf(t, &mustP256(t).PublicKey)[0]
	p384 := offerOf(t, &mustP384(t).PublicKey)[0]

	for _, tc := range []struct {
		name  string
		offer []OfferedKey
		want  string
	}{
		{"p256 first", []OfferedKey{p256, p384}, KEMP256},
		{"p384 first", []OfferedKey{p384, p256}, KEMP384},
		{"unknown and unapproved first", []OfferedKey{unknown, refused, p384, p256}, KEMP384},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, err := Seal(tc.offer, goodMeta(), secret)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			var names []string
			for _, o := range tc.offer {
				names = append(names, o.Suite)
			}
			if env.Suite != tc.want || !slices.Equal(env.Offer, names) {
				t.Fatalf("suite %q of offer %q, want %q of %q", env.Suite, env.Offer, tc.want, names)
			}
		})
	}

	env, err := Seal([]OfferedKey{unknown, refused}, goodMeta(), secret)
	if env != nil || !errors.Is(err, ErrUnsupportedKey) {
		t.Fatalf("no admitted suite = (%v, %v), want ErrUnsupportedKey", env, err)
	}
	var badKey *UnsupportedRecipientKeyError
	if _, err := Seal([]OfferedKey{{Suite: KEMP256, PublicKey: []byte{1}}}, goodMeta(), secret); !errors.As(err, &badKey) {
		t.Fatalf("a key its suite cannot read = %v, want UnsupportedRecipientKeyError", err)
	}
}

// TestSeal_RefusesARepeatedSuiteName: an offer that names one suite twice is
// refused before anything is sealed, whether the repeated suite is the one
// that would be chosen or one this build does not know.
func TestSeal_RefusesARepeatedSuiteName(t *testing.T) {
	secret := []byte("secret-key-material-bytes-32byte")
	unknown := OfferedKey{Suite: "of-a-later-build", PublicKey: []byte{1}}
	p256 := offerOf(t, &mustP256(t).PublicKey)[0]
	p256Other := offerOf(t, &mustP256(t).PublicKey)[0]
	p384 := offerOf(t, &mustP384(t).PublicKey)[0]
	for _, tc := range []struct {
		name  string
		offer []OfferedKey
	}{
		{"the chosen suite, one key", []OfferedKey{p256, p256}},
		{"the chosen suite, two keys", []OfferedKey{p256, p384, p256Other}},
		{"a suite that is not chosen", []OfferedKey{p384, p256, p256Other}},
		{"an unknown suite", []OfferedKey{unknown, p256, unknown}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, err := Seal(tc.offer, goodMeta(), secret)
			if env != nil || !errors.Is(err, ErrUnsupportedKey) {
				t.Fatalf("Seal = (%v, %v), want ErrUnsupportedKey and no envelope", env, err)
			}
		})
	}
}

// suiteRecipient is a node that offers one suite.
type suiteRecipient struct {
	suite string
	offer []OfferedKey
	recv  *Receiver
}

// newSuiteRecipient generates a key of the suite and the Receiver that holds it.
func newSuiteRecipient(t *testing.T, suite string) suiteRecipient {
	t.Helper()
	s, err := LookupSuite(suite)
	if err != nil {
		t.Fatal(err)
	}
	sk, err := s.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	recv, err := NewReceiver([]Decrypter{sk}, goodMeta().TargetNodeID)
	if err != nil {
		t.Fatalf("NewReceiver(%s): %v", suite, err)
	}
	return suiteRecipient{suite, []OfferedKey{{Suite: suite, PublicKey: sk.PublicKey().Bytes()}}, recv}
}

// TestSealOpen_RoundTripEverySuite: an envelope sealed to a recipient of each
// suite opens with that recipient's Receiver and with no other recipient's,
// neither one of the same suite nor one of any other.
func TestSealOpen_RoundTripEverySuite(t *testing.T) {
	var nodes []suiteRecipient
	for _, name := range SuiteNames() {
		if requireRefusedInFIPSMode(t, name) {
			continue
		}
		nodes = append(nodes, newSuiteRecipient(t, name), newSuiteRecipient(t, name))
	}
	secret := []byte("secret-key-material-bytes-32byte")
	for i, to := range nodes {
		env, err := Seal(to.offer, goodMeta(), secret)
		if err != nil {
			t.Fatalf("%s: Seal: %v", to.suite, err)
		}
		for j, node := range nodes {
			got, err := node.recv.Open(env)
			switch {
			case i == j:
				if err != nil || !bytes.Equal(got, secret) {
					t.Errorf("%s: the recipient's Open = %q, %v", to.suite, got, err)
				}
			case node.suite == to.suite:
				if !errors.Is(err, ErrDecrypt) || got != nil {
					t.Errorf("%s: another node of the suite: Open = %q, %v, want ErrDecrypt", to.suite, got, err)
				}
			default:
				if !errors.Is(err, ErrSuiteNotOffered) || got != nil {
					t.Errorf("%s: a node of %s: Open = %q, %v, want ErrSuiteNotOffered", to.suite, node.suite, got, err)
				}
			}
		}
	}
}

// TestSealOpen_SecondOfferedKey: a sender that does not admit the first suite a
// node offers seals to the second, and the node opens the envelope with its
// second key. The sender is in FIPS mode and the node is not.
func TestSealOpen_SecondOfferedKey(t *testing.T) {
	if requireRefusedInFIPSMode(t, KEMX25519) {
		return
	}
	x25519, err := suites[KEMX25519].GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	p256 := mustP256(t)
	recv, err := NewReceiver([]Decrypter{x25519, softwareDecrypter(t, p256)}, goodMeta().TargetNodeID)
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	offer := append([]OfferedKey{{Suite: KEMX25519, PublicKey: x25519.PublicKey().Bytes()}}, offerOf(t, &p256.PublicKey)...)
	secret := []byte("secret-key-material-bytes-32byte")

	var env *Envelope
	t.Run("sender", func(t *testing.T) {
		withFIPSMode(t, true)
		if env, err = Seal(offer, goodMeta(), secret); err != nil {
			t.Fatalf("Seal: %v", err)
		}
	})
	if env == nil || env.Suite != KEMP256 || !slices.Equal(env.Offer, []string{KEMX25519, KEMP256}) {
		t.Fatalf("envelope = %+v, want the second suite of the whole offer", env)
	}
	got, err := recv.Open(env)
	if err != nil || !bytes.Equal(got, secret) {
		t.Fatalf("Open = %q, %v, want the sealed plaintext", got, err)
	}
}

// twoSuiteNode is a node that offers P-384 and then P-256.
func twoSuiteNode(t *testing.T) ([]OfferedKey, *Receiver) {
	t.Helper()
	p384, p256 := mustP384(t), mustP256(t)
	recv, err := NewReceiver([]Decrypter{softwareDecrypter(t, p384), softwareDecrypter(t, p256)}, goodMeta().TargetNodeID)
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	return offerOf(t, &p384.PublicKey, &p256.PublicKey), recv
}

// TestOpen_RewrittenSuiteFailsDecrypt: a suite rewritten in transit to another
// one the node offers makes Open fail closed.
func TestOpen_RewrittenSuiteFailsDecrypt(t *testing.T) {
	offer, recv := twoSuiteNode(t)
	env, err := Seal(offer, goodMeta(), []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if env.Suite != KEMP384 {
		t.Fatalf("suite = %q, want the first offered", env.Suite)
	}
	env.Suite = KEMP256
	if _, err := recv.Open(env); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("rewritten suite: %v, want ErrDecrypt", err)
	}
	env.Suite = KEMP384
	if _, err := recv.Open(env); err != nil {
		t.Fatalf("the envelope as sealed: %v", err)
	}
}

// TestOpen_RewrittenOfferFailsDecrypt: an offer rewritten in transit makes Open
// fail closed, and so does one that was shortened before the sender saw it,
// both as it arrives and rewritten back to what the node offers.
func TestOpen_RewrittenOfferFailsDecrypt(t *testing.T) {
	offer, recv := twoSuiteNode(t)
	secret := []byte("secret-key-material-bytes-32byte")
	for _, tc := range []struct {
		name  string
		seen  []OfferedKey // the offer the sender sealed to
		names []string     // the offer the envelope arrives with
	}{
		{"one dropped", offer, []string{KEMP384}},
		{"reordered", offer, []string{KEMP256, KEMP384}},
		{"one added", offer, []string{KEMP384, KEMP256, KEMMLKEM768}},
		{"shortened before the sender", offer[1:], []string{KEMP256}},
		{"shortened, then restored", offer[1:], []string{KEMP384, KEMP256}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, err := Seal(tc.seen, goodMeta(), secret)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			env.Offer = tc.names
			if _, err := recv.Open(env); !errors.Is(err, ErrDecrypt) {
				t.Fatalf("offer %q: %v, want ErrDecrypt", tc.names, err)
			}
		})
	}
}

// TestOpen_SuiteNotOfferedRefused: an envelope that names a registered suite
// the node did not offer is refused, and so is one of no registered suite.
func TestOpen_SuiteNotOfferedRefused(t *testing.T) {
	offer, recv := twoSuiteNode(t)
	env, err := Seal(offer, goodMeta(), []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	for _, name := range []string{KEMMLKEM768P256, "of-a-later-build"} {
		env.Suite = name
		if _, err := recv.Open(env); !errors.Is(err, ErrSuiteNotOffered) {
			t.Fatalf("suite %q: %v, want ErrSuiteNotOffered", name, err)
		}
	}
}

// TestOpen_SuiteRefusedOnceFIPSModeIsOn proves Open asks the registry again: a
// suite FIPS mode refuses is not opened by a Receiver that already holds a key.
func TestOpen_SuiteRefusedOnceFIPSModeIsOn(t *testing.T) {
	if requireRefusedInFIPSMode(t, KEMX25519) {
		return
	}
	node := newSuiteRecipient(t, KEMX25519)
	env, err := Seal(node.offer, goodMeta(), []byte("secret-key-material-bytes-32byte"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	withFIPSMode(t, true)
	var notApproved *SuiteNotApprovedError
	if _, err := node.recv.Open(env); !errors.As(err, &notApproved) {
		t.Fatalf("Open = %v, want SuiteNotApprovedError", err)
	}
}

// A node whose key is held on a device opens its deliveries through
// NewDecrypter: the device performs the key agreement, and the scalar is
// never asked for.
func TestReceiver_DeviceHeldKeyOpens(t *testing.T) {
	recip := mustP256(t)
	ek, err := recip.ECDH()
	if err != nil {
		t.Fatalf("ECDH: %v", err)
	}
	device := &deviceKX{key: ek}
	dec, err := NewDecrypter(KEMP256, device, nil)
	if err != nil {
		t.Fatalf("NewDecrypter: %v", err)
	}
	if _, err := dec.Bytes(); err == nil {
		t.Fatal("a device-held decrypter must not serialize its private key")
	}

	secret := []byte("32-byte-root-key-or-sealed-blob!")
	env, err := Seal(offerOf(t, &recip.PublicKey), goodMeta(), secret)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	r, err := NewReceiver([]Decrypter{dec}, goodMeta().TargetNodeID)
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	got, err := r.Open(env)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !bytes.Equal(got, secret) {
		t.Fatalf("round-trip mismatch: %q", got)
	}
	if device.ops == 0 {
		t.Fatal("the device performed no key agreement")
	}
}

func TestOpen_MalformedEnvelope(t *testing.T) {
	recip := mustP256(t)
	r := newReceiver(t, recip, "node-b", time.Now())
	good := func() *Envelope {
		e, err := Seal(offerOf(t, &recip.PublicKey), goodMeta(), []byte("secret-key-material-bytes-32byte"))
		if err != nil {
			t.Fatalf("seal: %v", err)
		}
		return e
	}
	cases := []struct {
		name string
		env  *Envelope
		want error
	}{
		{"nil", nil, ErrMalformedEnvelope},
		{"no-suite", func() *Envelope { e := good(); e.Suite = ""; return e }(), ErrMalformedEnvelope},
		{"no-offer", func() *Envelope { e := good(); e.Offer = nil; return e }(), ErrMalformedEnvelope},
		{"empty-payload", func() *Envelope { e := good(); e.Payload = nil; return e }(), ErrMalformedEnvelope},
		{"short-nonce", func() *Envelope { e := good(); e.Nonce = e.Nonce[:8]; return e }(), ErrMalformedEnvelope},
		{"zero-issuedat", func() *Envelope { e := good(); e.IssuedAt = time.Time{}; return e }(), ErrMalformedEnvelope},
		{"bad-meta", func() *Envelope { e := good(); e.TenantID = ""; return e }(), ErrInvalidMeta},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := r.Open(tc.env); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}
}

func TestSealInfo_DistinctPerContext(t *testing.T) {
	nonce := bytes.Repeat([]byte{1}, nonceLen)
	at := time.Unix(1700000000, 0).UTC()
	offer := []string{KEMP384, KEMP256}
	info := func(meta Meta, rel string, at time.Time) []byte {
		return sealInfo(KEMP384, offer, meta, rel, nonce, at)
	}
	base := info(goodMeta(), "0.59.0", at)

	other := goodMeta()
	other.ShardID = 43
	if bytes.Equal(base, info(other, "0.59.0", at)) {
		t.Fatal("different shard must yield different info")
	}
	if bytes.Equal(base, info(goodMeta(), "0.59.0", at.Add(1))) {
		t.Fatal("different IssuedAt must yield different info")
	}
	if bytes.Equal(base, info(goodMeta(), "0.60.0", at)) {
		t.Fatal("different release must yield different info")
	}
	if bytes.Equal(base, sealInfo(KEMP256, offer, goodMeta(), "0.59.0", nonce, at)) {
		t.Fatal("different suite must yield different info")
	}
	for _, o := range [][]string{nil, {KEMP384}, {KEMP256, KEMP384}, {KEMP384, KEMP256, KEMP256}, {KEMP384 + KEMP256}} {
		if bytes.Equal(base, sealInfo(KEMP384, o, goodMeta(), "0.59.0", nonce, at)) {
			t.Fatalf("offer %q must yield different info", o)
		}
	}
	// Determinism.
	if !bytes.Equal(base, info(goodMeta(), "0.59.0", at)) {
		t.Fatal("sealInfo must be deterministic")
	}
}
