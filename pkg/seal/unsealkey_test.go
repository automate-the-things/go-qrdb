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

package seal

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/fips140"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// fixtureUnsealKeyHex and fixtureRootKeyHex are AES-256 keys drawn fresh for
// each test run, so no key material lives in the source. Every test that
// uses them is a round trip or a tamper check, never a known-answer vector.
var (
	fixtureUnsealKeyHex = freshKeyHex()
	fixtureRootKeyHex   = freshKeyHex()
)

// freshKeyHex returns 32 bytes from crypto/rand, hex-encoded.
func freshKeyHex() string {
	k := make([]byte, 32)
	_, _ = rand.Read(k) // crypto/rand.Read never returns an error; it crashes the program instead
	return hex.EncodeToString(k)
}

const (
	// fixtureRootKeyPath feeds the AAD.
	fixtureRootKeyPath = "core/seal/root-key"

	// wireNonceLen is the nonce width the envelope carries, written as a
	// literal on purpose: deriving it from AlgAES256GCM.NonceSize() would make
	// the assertions circular.
	wireNonceLen = 12

	// headerHex is the algorithm header of a wrap: version 1, AES-256-GCM, no
	// KDF, no MAC, no parameters. A literal, so that the tests do not take it
	// from the writer.
	headerHex = "01" + "0b4145532d3235362d47434d" + "00" + "00" + "0000"

	// v1WrappedBlob is a wrapped-root-key blob in the format that predates
	// holder rosters (version 1, no roster, AAD without a digest).
	v1WrappedBlob = `{"version":1,"algorithm":3,"nonce":"ldqVJZV9492DHKT2","ciphertext":"I6vXL9ILPwMKfR67HCO1D6dNgNZ3ood/SC3xzPJROfezBB7oQsEGxNizXHv+qMqa"}`
)

func fixtureBarrier() *StorageBarrier {
	return &StorageBarrier{config: BarrierConfig{RootKeyPath: fixtureRootKeyPath}}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("decode hex vector: %v", err)
	}
	return b
}

// fixtureRoster returns a valid 2-of-3 roster for domain.
func fixtureRoster(t *testing.T, domain QuorumDomain) *HolderRoster {
	t.Helper()
	d := newCaptureDistributor()
	d.setHolders(domain, "h1", "h2", "h3")
	r, err := d.PrepareRoster(context.Background(), domain, 2, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// wrapFixture wraps the fixture root key under the fixture key for domain and
// decodes the result.
func wrapFixture(t *testing.T, b *StorageBarrier, domain QuorumDomain) (*wrappedRootKey, []byte) {
	t.Helper()
	blob, digest, err := b.wrapRootKey(domain, mustHex(t, fixtureUnsealKeyHex), mustHex(t, fixtureRootKeyHex), fixtureRoster(t, domain))
	if err != nil {
		t.Fatalf("wrapRootKey: %v", err)
	}
	var w wrappedRootKey
	if err := json.Unmarshal(blob, &w); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return &w, digest
}

// TestWrappedRootKey_WritesSeparateNonceFormat pins the envelope's wire shape:
// the nonce in its own field, a fresh one on every sealing, and a ciphertext
// an independently built AEAD opens under the documented AAD.
func TestWrappedRootKey_WritesSeparateNonceFormat(t *testing.T) {
	b := fixtureBarrier()
	w, digest := wrapFixture(t, b, DomainUnseal)
	if w.Version != wrappedRootKeyVersion || len(w.Roster) == 0 {
		t.Fatalf("blob version %d, roster %d bytes", w.Version, len(w.Roster))
	}
	if got := hex.EncodeToString(w.Header); got != headerHex {
		t.Fatalf("header = %s, want %s", got, headerHex)
	}
	if len(w.Nonce) != wireNonceLen || len(w.Ciphertext) != 48 {
		t.Fatalf("nonce/ciphertext = %d/%d, want %d/48", len(w.Nonce), len(w.Ciphertext), wireNonceLen)
	}
	other, _ := wrapFixture(t, b, DomainUnseal)
	if bytes.Equal(w.Nonce, other.Nonce) {
		t.Fatal("two sealings produced the same nonce -- the nonce is not being sampled")
	}

	// Open with an AEAD built from the stdlib, sharing no code with the writer.
	block, err := aes.NewCipher(mustHex(t, fixtureUnsealKeyHex))
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatal(err)
	}
	aad := []byte("go-qrdb/seal/wrapped-root-key/v3|" + fixtureRootKeyPath + "|unseal|" + hex.EncodeToString(digest) + "|" + headerHex)
	rejoined := append(append([]byte{}, w.Nonce...), w.Ciphertext...)
	// #nosec G407 -- nonce argument MUST be nil: this AEAD reads the nonce from the front of the frame.
	got, err := aead.Open(nil, nil, rejoined, aad)
	if err != nil {
		t.Fatalf("independent open under the documented AAD: %v", err)
	}
	if !bytes.Equal(got, mustHex(t, fixtureRootKeyHex)) {
		t.Fatalf("round-trip root key = %x", got)
	}
}

// TestWrappedRootKey_RoundTrip opens what wrapRootKey wrote.
func TestWrappedRootKey_RoundTrip(t *testing.T) {
	b := fixtureBarrier()
	w, digest := wrapFixture(t, b, DomainUnseal)
	buf, err := b.unwrapRootKey(DomainUnseal, w, digest, mustHex(t, fixtureUnsealKeyHex))
	if err != nil {
		t.Fatal(err)
	}
	if got := protectedBytes(t, buf); !bytes.Equal(got, mustHex(t, fixtureRootKeyHex)) {
		t.Fatalf("root key = %x", got)
	}
}

// TestWrappedRootKey_RejectsWrongUnsealKey asserts the SPECIFIC error: a
// recovery operator must be told their shares are wrong, not that the blob is
// damaged.
func TestWrappedRootKey_RejectsWrongUnsealKey(t *testing.T) {
	b := fixtureBarrier()
	w, digest := wrapFixture(t, b, DomainUnseal)
	wrong := mustHex(t, fixtureUnsealKeyHex)
	wrong[0] ^= 0xff
	if _, err := b.unwrapRootKey(DomainUnseal, w, digest, wrong); err != ErrUnsealKeyMismatch {
		t.Fatalf("err = %v, want ErrUnsealKeyMismatch", err)
	}
}

// TestWrappedRootKey_RosterDigestIsAuthenticated is the tamper property the
// roster binding exists for: the right key over a different roster digest
// does not open.
func TestWrappedRootKey_RosterDigestIsAuthenticated(t *testing.T) {
	b := fixtureBarrier()
	w, digest := wrapFixture(t, b, DomainUnseal)
	forged := append([]byte(nil), digest...)
	forged[0] ^= 0x01
	if _, err := b.unwrapRootKey(DomainUnseal, w, forged, mustHex(t, fixtureUnsealKeyHex)); err != ErrUnsealKeyMismatch {
		t.Fatalf("err = %v, want ErrUnsealKeyMismatch", err)
	}
}

// TestWrappedRootKey_DomainIsAuthenticated pins that an unseal-domain blob
// cannot be opened as the recovery domain (or vice versa).
func TestWrappedRootKey_DomainIsAuthenticated(t *testing.T) {
	b := fixtureBarrier()
	w, digest := wrapFixture(t, b, DomainUnseal)
	if _, err := b.unwrapRootKey(DomainRecovery, w, digest, mustHex(t, fixtureUnsealKeyHex)); err != ErrUnsealKeyMismatch {
		t.Fatalf("err = %v, want ErrUnsealKeyMismatch", err)
	}
	var bad *InvalidRosterError
	if _, _, err := b.wrapRootKey(DomainRecovery, mustHex(t, fixtureUnsealKeyHex), mustHex(t, fixtureRootKeyHex), fixtureRoster(t, DomainUnseal)); !errors.As(err, &bad) {
		t.Fatalf("wrapping a roster under another domain = %v", err)
	}
	if _, _, err := b.wrapRootKey(DomainUnseal, mustHex(t, fixtureUnsealKeyHex), mustHex(t, fixtureRootKeyHex), nil); !errors.As(err, &bad) {
		t.Fatalf("wrapping with no roster = %v", err)
	}
}

// TestWrappedRootKey_RejectsForeignRootKeyPath proves the AAD binds the blob
// to its barrier.
func TestWrappedRootKey_RejectsForeignRootKeyPath(t *testing.T) {
	origin := fixtureBarrier()
	w, digest := wrapFixture(t, origin, DomainUnseal)
	if _, err := origin.unwrapRootKey(DomainUnseal, w, digest, mustHex(t, fixtureUnsealKeyHex)); err != nil {
		t.Fatalf("originating barrier could not open its own blob: %v", err)
	}
	foreign := &StorageBarrier{config: BarrierConfig{RootKeyPath: "tenants/other/seal/root-key"}}
	if _, err := foreign.unwrapRootKey(DomainUnseal, w, digest, mustHex(t, fixtureUnsealKeyHex)); err == nil {
		t.Fatal("unwrapRootKey accepted a blob sealed under a different RootKeyPath")
	}
}

// TestWrappedRootKey_ErrorPrecedence pins which error wins when an input fails
// BOTH the key-length check and the nonce-width check.
func TestWrappedRootKey_ErrorPrecedence(t *testing.T) {
	b := fixtureBarrier()
	w, digest := wrapFixture(t, b, DomainUnseal)
	w.Nonce = w.Nonce[:len(w.Nonce)-1]
	shortKey := mustHex(t, fixtureUnsealKeyHex)[:16]
	if _, err := b.unwrapRootKey(DomainUnseal, w, digest, shortKey); err != ErrUnsealKeyMismatch {
		t.Fatalf("short key + bad nonce: err = %v, want ErrUnsealKeyMismatch", err)
	}
	if _, err := b.unwrapRootKey(DomainUnseal, w, digest, mustHex(t, fixtureUnsealKeyHex)); err != ErrWrappedRootKeyCorrupt {
		t.Fatalf("valid-length key + bad nonce: err = %v, want ErrWrappedRootKeyCorrupt", err)
	}
}

// TestWrappedRootKey_RejectsTruncatedNonce holds the nonce-width check on the
// format constant.
func TestWrappedRootKey_RejectsTruncatedNonce(t *testing.T) {
	for name, mutate := range map[string]func(*wrappedRootKey){
		"short nonce": func(w *wrappedRootKey) { w.Nonce = w.Nonce[:len(w.Nonce)-1] },
		"empty nonce": func(w *wrappedRootKey) { w.Nonce = nil },
		"long nonce":  func(w *wrappedRootKey) { w.Nonce = append(w.Nonce, 0x00) },
		"version":     func(w *wrappedRootKey) { w.Version = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			b := fixtureBarrier()
			w, digest := wrapFixture(t, b, DomainUnseal)
			mutate(w)
			if _, err := b.unwrapRootKey(DomainUnseal, w, digest, mustHex(t, fixtureUnsealKeyHex)); err != ErrWrappedRootKeyCorrupt {
				t.Fatalf("err = %v, want ErrWrappedRootKeyCorrupt", err)
			}
		})
	}
}

// TestWrappedRootKey_HeaderInAssociatedData proves the algorithm header is
// authenticated: a blob does not open under a header other than the one it was
// sealed with, even when both name the same algorithm.
func TestWrappedRootKey_HeaderInAssociatedData(t *testing.T) {
	b := fixtureBarrier()
	key, root := mustHex(t, fixtureUnsealKeyHex), mustHex(t, fixtureRootKeyHex)
	w, digest := wrapFixture(t, b, DomainUnseal)
	aead, err := b.unsealKeyAEAD(key)
	if err != nil {
		t.Fatal(err)
	}

	// The registry has one AEAD, so another readable header cannot be put in the
	// blob. Sealing under a changed header instead gives the same mismatch.
	for name, sealedUnder := range map[string][]byte{
		"no header":      nil,
		"another header": append(mustHex(t, headerHex), 0x00),
	} {
		t.Run(name, func(t *testing.T) {
			forged := *w
			forged.Nonce, forged.Ciphertext, err = sealWrapped(aead, wireNonceLen, root, b.wrappedKeyAAD(DomainUnseal, digest, sealedUnder))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := b.unwrapRootKey(DomainUnseal, &forged, digest, key); !errors.Is(err, ErrUnsealKeyMismatch) {
				t.Fatalf("err = %v, want ErrUnsealKeyMismatch", err)
			}
		})
	}
}

// TestWrappedRootKey_RefusesHeaderThatDoesNotFit covers every header a wrapped
// root key does not carry. Each is refused with the algparams error, from the
// stored blob and with the right key alike, and never as wrong shares.
func TestWrappedRootKey_RefusesHeaderThatDoesNotFit(t *testing.T) {
	marshal := func(h algparams.Header) []byte {
		raw, err := h.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	var (
		missing     *algparams.MissingHeaderError
		malformed   *algparams.MalformedHeaderError
		unsupported *algparams.UnsupportedAlgorithmError
	)
	for name, tc := range map[string]struct {
		header []byte
		want   any
	}{
		"no header":         {nil, &missing},
		"another version":   {append([]byte{0x02}, mustHex(t, headerHex)[1:]...), &missing},
		"cut short":         {mustHex(t, headerHex)[:9], &malformed},
		"trailing bytes":    {append(mustHex(t, headerHex), 0x00), &malformed},
		"with a MAC":        {marshal(algparams.Header{AEAD: algparams.AES256GCM, MAC: algparams.HMACSHA256}), &malformed},
		"with a KDF":        {marshal(algparams.Header{AEAD: algparams.AES256GCM, KDF: algparams.HKDFSHA256, KDFOutputLength: 32}), &malformed},
		"a KDF, no AEAD":    {marshal(algparams.Header{KDF: algparams.HKDFSHA256, KDFOutputLength: 32}), &malformed},
		"unknown algorithm": {append([]byte{0x01, 0x04, 'N', 'O', 'N', 'E'}, 0, 0, 0, 0), &unsupported},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			b := &StorageBarrier{base: NewMemoryBackend(), config: BarrierConfig{RootKeyPath: fixtureRootKeyPath}}
			w, digest := wrapFixture(t, b, DomainUnseal)
			w.Header = tc.header
			_, err := b.unwrapRootKey(DomainUnseal, w, digest, mustHex(t, fixtureUnsealKeyHex))
			if !errors.Is(err, ErrWrappedRootKeyCorrupt) || !errors.As(err, tc.want) {
				t.Fatalf("unwrap: err = %v, want ErrWrappedRootKeyCorrupt with %T", err, tc.want)
			}
			fields := wrapFields(t, w)
			if tc.header == nil {
				delete(fields, "header")
			}
			if err := b.base.Put(ctx, b.wrappedKeyPath(DomainUnseal), mustJSON(t, fields)); err != nil {
				t.Fatal(err)
			}
			if _, _, err := b.HolderRoster(ctx, DomainUnseal); !errors.Is(err, ErrWrappedRootKeyCorrupt) || !errors.As(err, tc.want) {
				t.Fatalf("load: err = %v, want ErrWrappedRootKeyCorrupt with %T", err, tc.want)
			}
		})
	}
}

// TestWrappedRootKey_Version2Refused holds that the form before the algorithm
// header is refused while the node is still sealed, with the error that says
// the header is missing, and that a node armed for its first key does not take
// such a blob for an absent one.
func TestWrappedRootKey_Version2Refused(t *testing.T) {
	ctx := context.Background()
	blob, err := os.ReadFile(formatgolden.Path(wrappedRootFormat, 2, "json"))
	if err != nil {
		t.Fatal(err)
	}
	b := &StorageBarrier{base: NewMemoryBackend(), config: BarrierConfig{RootKeyPath: goldenWrappedRootKeyPath}}
	if err := b.base.Put(ctx, b.wrappedKeyPath(DomainUnseal), blob); err != nil {
		t.Fatal(err)
	}
	refused := func(what string, err error) {
		t.Helper()
		var missing *algparams.MissingHeaderError
		if !errors.Is(err, ErrWrappedRootKeyCorrupt) || !errors.As(err, &missing) {
			t.Fatalf("%s: err = %v, want ErrWrappedRootKeyCorrupt with MissingHeaderError", what, err)
		}
	}
	_, _, err = b.HolderRoster(ctx, DomainUnseal)
	refused("roster", err)
	_, err = b.resolveDomainKey(ctx, DomainUnseal, mustHex(t, fixtureUnsealKeyHex))
	refused("quorum key", err)

	b.arming.Store(&shamirArming{roster: fixtureRoster(t, DomainUnseal)})
	_, _, err = b.HolderRoster(ctx, DomainUnseal)
	refused("roster of an armed node", err)

	// Relabelled as version 3, the blob still has no header.
	var w wrappedRootKey
	if err := json.Unmarshal(blob, &w); err != nil {
		t.Fatal(err)
	}
	w.Version = wrappedRootKeyVersion
	_, err = b.unwrapRootKey(DomainUnseal, &w, nil, mustHex(t, fixtureUnsealKeyHex))
	refused("relabelled", err)
}

// TestLoadWrapped_OnlyAnAbsentBlobIsRosterMissing separates the absent blob
// from one that is there and cannot be read: a blob written before holder
// rosters is refused for its missing algorithm header.
func TestLoadWrapped_OnlyAnAbsentBlobIsRosterMissing(t *testing.T) {
	ctx := context.Background()
	backend := NewMemoryBackend()
	b := &StorageBarrier{base: backend, config: BarrierConfig{RootKeyPath: fixtureRootKeyPath}}

	if _, _, err := b.HolderRoster(ctx, DomainUnseal); !errors.Is(err, ErrHolderRosterMissing) {
		t.Fatalf("no blob: err = %v, want ErrHolderRosterMissing", err)
	}
	if err := backend.Put(ctx, b.wrappedKeyPath(DomainUnseal), []byte(v1WrappedBlob)); err != nil {
		t.Fatal(err)
	}
	var missing *algparams.MissingHeaderError
	if _, _, err := b.HolderRoster(ctx, DomainUnseal); !errors.Is(err, ErrWrappedRootKeyCorrupt) || !errors.As(err, &missing) {
		t.Fatalf("v1 blob: err = %v, want ErrWrappedRootKeyCorrupt with MissingHeaderError", err)
	}
	if err := backend.Put(ctx, b.wrappedKeyPath(DomainUnseal), []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.HolderRoster(ctx, DomainUnseal); !errors.Is(err, ErrWrappedRootKeyCorrupt) {
		t.Fatalf("corrupt blob: err = %v, want ErrWrappedRootKeyCorrupt", err)
	}
	var invalid *QuorumOpInvalidError
	if _, _, err := b.HolderRoster(ctx, QuorumDomain("elsewhere")); !errors.As(err, &invalid) {
		t.Fatalf("unknown domain: err = %v", err)
	}
}

// TestLoadWrapped_RefusesARosterFromAnotherDomain pins that a blob moved from
// the recovery path onto the unseal path is refused before any key is tried.
func TestLoadWrapped_RefusesARosterFromAnotherDomain(t *testing.T) {
	ctx := context.Background()
	backend := NewMemoryBackend()
	b := &StorageBarrier{base: backend, config: BarrierConfig{RootKeyPath: fixtureRootKeyPath}}
	blob, _, err := b.wrapRootKey(DomainRecovery, mustHex(t, fixtureUnsealKeyHex), mustHex(t, fixtureRootKeyHex), fixtureRoster(t, DomainRecovery))
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Put(ctx, b.wrappedKeyPath(DomainUnseal), blob); err != nil {
		t.Fatal(err)
	}
	var bad *InvalidRosterError
	if _, _, err := b.HolderRoster(ctx, DomainUnseal); !errors.As(err, &bad) {
		t.Fatalf("err = %v, want InvalidRosterError", err)
	}
}

// TestArmedNode_RefusesAStoredBlobWithoutARoster holds that an armed node uses
// its armed roster only while it has no wrapped blob. One that is there without
// a roster is refused before a round opens, and for its header first.
func TestArmedNode_RefusesAStoredBlobWithoutARoster(t *testing.T) {
	ctx := context.Background()
	first := newHolderFixture(t, 2, 3)
	for name, tc := range map[string]struct {
		absent     []string
		headerless bool // the refusal names the missing header
	}{
		"no header, no roster": {[]string{"header", "roster"}, true},
		"no roster":            {[]string{"roster"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			n := newArmedNode(t, first)
			if _, _, err := n.b.HolderRoster(ctx, DomainUnseal); err != nil {
				t.Fatalf("no blob: err = %v, want the armed roster", err)
			}
			w, _ := wrapFixture(t, n.b, DomainUnseal)
			fields := wrapFields(t, w)
			for _, f := range tc.absent {
				delete(fields, f)
			}
			if err := n.b.base.Put(ctx, n.b.wrappedKeyPath(DomainUnseal), mustJSON(t, fields)); err != nil {
				t.Fatal(err)
			}
			refused := func(what string, err error) {
				t.Helper()
				var missing *algparams.MissingHeaderError
				if !errors.Is(err, ErrWrappedRootKeyCorrupt) || errors.Is(err, ErrHolderRosterMissing) || errors.As(err, &missing) != tc.headerless {
					t.Fatalf("%s: err = %v, want ErrWrappedRootKeyCorrupt (missing header: %v)", what, err, tc.headerless)
				}
			}
			_, _, err := n.b.HolderRoster(ctx, DomainUnseal)
			refused("roster", err)
			_, err = n.submit("h1", first.dist.share(DomainUnseal, "h1"))
			refused("share", err)
		})
	}
}

// storedHeaderForms returns forms the header field of a stored wrapped blob can
// have and the error each is refused with. A nil form is a field that is absent.
func storedHeaderForms(t *testing.T) map[string]struct {
	form json.RawMessage
	want any
} {
	t.Helper()
	var numbers []int
	for _, c := range mustHex(t, headerHex) {
		numbers = append(numbers, int(c))
	}
	var (
		missing   *algparams.MissingHeaderError
		malformed *algparams.MalformedHeaderError
	)
	return map[string]struct {
		form json.RawMessage
		want any
	}{
		"absent":           {nil, &missing},
		"array of numbers": {mustJSON(t, numbers), &malformed},
		"invalid base64":   {json.RawMessage(`"AQ*="`), &malformed},
		"null":             {json.RawMessage(`null`), &malformed},
		"object":           {json.RawMessage(`{}`), &malformed},
	}
}

// withHeaderForm returns w's stored JSON with form as its header field.
func withHeaderForm(t *testing.T, w *wrappedRootKey, form json.RawMessage) []byte {
	t.Helper()
	fields := wrapFields(t, w)
	if fields["header"] = form; form == nil {
		delete(fields, "header")
	}
	return mustJSON(t, fields)
}

// TestLoadWrapped_HeaderIsABase64String holds that a load takes a base64 string
// as the algorithm header and nothing else, and that the refusal says whether
// the header is missing or malformed.
func TestLoadWrapped_HeaderIsABase64String(t *testing.T) {
	ctx := context.Background()
	for name, tc := range storedHeaderForms(t) {
		t.Run(name, func(t *testing.T) {
			b := &StorageBarrier{base: NewMemoryBackend(), config: BarrierConfig{RootKeyPath: fixtureRootKeyPath}}
			w, _ := wrapFixture(t, b, DomainUnseal)
			if err := b.base.Put(ctx, b.wrappedKeyPath(DomainUnseal), withHeaderForm(t, w, tc.form)); err != nil {
				t.Fatal(err)
			}
			if _, _, err := b.HolderRoster(ctx, DomainUnseal); !errors.Is(err, ErrWrappedRootKeyCorrupt) || !errors.As(err, tc.want) {
				t.Fatalf("load: err = %v, want ErrWrappedRootKeyCorrupt with %T", err, tc.want)
			}
		})
	}
}

// wrapFields returns the fields of w's stored JSON, so that a test can store a
// blob that lacks one or holds another form of it.
func wrapFields(t *testing.T, w *wrappedRootKey) map[string]json.RawMessage {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(mustJSON(t, w), &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

// mustJSON returns v's JSON.
func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// skipIfFIPS skips a test that must construct a caller-nonce AEAD, which
// GODEBUG=fips140=only refuses to construct at all; the caller-nonce branch is
// unreachable in a FIPS deployment.
func skipIfFIPS(t *testing.T) {
	t.Helper()
	if fips140.Enabled() {
		t.Skip("caller-nonce AEADs cannot be constructed under fips140=only; " +
			"this code path is unreachable in a FIPS deployment")
	}
}

// callerNonceProvider is an AEADProvider returning a classic caller-nonce
// AEAD, standing in for the hardware-backed providers BarrierConfig
// .AEADProvider accepts.
type callerNonceProvider struct{}

func (callerNonceProvider) NewAEAD(_ SymmetricAlgorithm, key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block) //nolint:gosec // deliberately the caller-nonce construction under test
}

// TestWrappedRootKey_CallerNonceProvider covers the caller-nonce half of the
// AEADProvider contract and the envelope's convention-independence.
func TestWrappedRootKey_CallerNonceProvider(t *testing.T) {
	skipIfFIPS(t)
	b := &StorageBarrier{config: BarrierConfig{RootKeyPath: fixtureRootKeyPath, AEADProvider: callerNonceProvider{}}}
	key := mustHex(t, fixtureUnsealKeyHex)
	w, digest := wrapFixture(t, b, DomainUnseal)
	if len(w.Nonce) != wireNonceLen || len(w.Ciphertext) != 48 {
		t.Fatalf("caller-nonce blob is %d/%d", len(w.Nonce), len(w.Ciphertext))
	}
	if _, err := b.unwrapRootKey(DomainUnseal, w, digest, key); err != nil {
		t.Fatalf("caller-nonce round trip: %v", err)
	}
	// A caller-nonce provider reads a blob the module-nonce default wrote.
	mw, mdigest := wrapFixture(t, fixtureBarrier(), DomainUnseal)
	if _, err := b.unwrapRootKey(DomainUnseal, mw, mdigest, key); err != nil {
		t.Fatalf("caller-nonce provider could not open a module-nonce blob: %v", err)
	}
}

// wideNonceProvider returns a caller-nonce AEAD whose nonce width disagrees
// with the width the envelope records for AES-256-GCM.
type wideNonceProvider struct{}

func (wideNonceProvider) NewAEAD(_ SymmetricAlgorithm, key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithNonceSize(block, 16) //nolint:gosec // deliberately a mismatched width
}

// TestWrappedRootKey_RejectsMismatchedProviderNonceWidth refuses, at wrap
// time, a provider whose blob the next unseal would reject.
func TestWrappedRootKey_RejectsMismatchedProviderNonceWidth(t *testing.T) {
	skipIfFIPS(t)
	b := &StorageBarrier{config: BarrierConfig{RootKeyPath: fixtureRootKeyPath, AEADProvider: wideNonceProvider{}}}
	_, _, err := b.wrapRootKey(DomainUnseal, mustHex(t, fixtureUnsealKeyHex), mustHex(t, fixtureRootKeyHex), fixtureRoster(t, DomainUnseal))
	if err != ErrWrappedRootKeyCorrupt {
		t.Fatalf("err = %v, want ErrWrappedRootKeyCorrupt", err)
	}
}
