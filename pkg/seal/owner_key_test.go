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
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

const (
	ownerKeyTestRoot    = "sys/owner-root"
	ownerKeyTestBarrier = "tenant/acme"
	ownerKeyTestNode    = "node-1"
	ownerKeyTestLabel   = "go-qrdb/seal/owner-key/v1|"
)

var ownerKeyTestAlgorithms = OwnerKeyAlgorithms{
	AEAD: []string{"AES-256-GCM"}, KDF: []string{"HKDF-SHA-256"},
}

// ownerKeyTestKey stands for one passkey: like the real one, it yields a
// secret for a salt and nothing else. The wraps are made with the standard
// library alone, not with the package under test.
type ownerKeyTestKey struct {
	entry []byte
	key   []byte
}

func newOwnerKeyTestKey(name string) *ownerKeyTestKey {
	entry := sha256.Sum256([]byte(name))
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return &ownerKeyTestKey{entry: entry[:], key: key}
}

func (k *ownerKeyTestKey) secret(salt []byte) []byte {
	mac := hmac.New(sha256.New, k.key)
	mac.Write(salt)
	return mac.Sum(nil)
}

func ownerKeyTestKEK(t *testing.T, secret, salt []byte, barrier string) []byte {
	t.Helper()
	kek, err := hkdf.Key(sha256.New, secret, salt, ownerKeyTestLabel+barrier, 32)
	if err != nil {
		t.Fatalf("derive the wrapping key: %v", err)
	}
	return kek
}

func ownerKeyTestAAD(header []byte, barrier, node string, entry []byte) []byte {
	aad := []byte(ownerKeyTestLabel)
	for _, field := range [][]byte{header, []byte(barrier), []byte(node), entry} {
		aad = binary.BigEndian.AppendUint32(aad, uint32(len(field)))
		aad = append(aad, field...)
	}
	return aad
}

func ownerKeyTestAEAD(t *testing.T, kek []byte) cipher.AEAD {
	t.Helper()
	block, err := aes.NewCipher(kek)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		t.Fatalf("GCM: %v", err)
	}
	return aead
}

// wrap wraps rootKey for k under a fresh salt.
func (k *ownerKeyTestKey) wrap(t *testing.T, rootKey, header []byte, barrier, node string) OwnerKeyWrap {
	t.Helper()
	salt := make([]byte, 32)
	_, _ = rand.Read(salt)
	aead := ownerKeyTestAEAD(t, ownerKeyTestKEK(t, k.secret(salt), salt, barrier))
	return OwnerKeyWrap{
		Entry: k.entry, Algorithms: header, Salt: salt,
		Ciphertext: aead.Seal(nil, nil, rootKey, ownerKeyTestAAD(header, barrier, node, k.entry)),
	}
}

// open opens w with k for the names and the entry given.
func (k *ownerKeyTestKey) open(t *testing.T, w OwnerKeyWrap, barrier, node string, entry []byte) ([]byte, error) {
	t.Helper()
	aead := ownerKeyTestAEAD(t, ownerKeyTestKEK(t, k.secret(w.Salt), w.Salt, barrier))
	return aead.Open(nil, nil, w.Ciphertext, ownerKeyTestAAD(w.Algorithms, barrier, node, entry))
}

func newOwnerKeyTestBarrier(t *testing.T, base StorageBackend) (*StorageBarrier, *mockAuditLogger) {
	t.Helper()
	audit := &mockAuditLogger{}
	b, err := NewStorageBarrier(testLogger(), base,
		BarrierConfig{RootKeyPath: ownerKeyTestRoot, AuditLogger: audit}, NewDeferredSoftwareStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	return b, audit
}

func beginOwnerKeyTestSeal(t *testing.T, b *StorageBarrier) *OwnerKeySeal {
	t.Helper()
	s, err := b.BeginOwnerKeySeal(context.Background(), ownerKeyTestBarrier, ownerKeyTestNode, ownerKeyTestAlgorithms)
	if err != nil {
		t.Fatalf("BeginOwnerKeySeal: %v", err)
	}
	t.Cleanup(s.Discard)
	return s
}

// wrapsOf wraps the root key of s for every key.
func wrapsOf(t *testing.T, s *OwnerKeySeal, keys ...*ownerKeyTestKey) []OwnerKeyWrap {
	t.Helper()
	var wraps []OwnerKeyWrap
	if err := s.WithBytes(func(rootKey []byte) error {
		for _, k := range keys {
			wraps = append(wraps, k.wrap(t, rootKey, s.Algorithms(), ownerKeyTestBarrier, ownerKeyTestNode))
		}
		return nil
	}); err != nil {
		t.Fatalf("WithBytes: %v", err)
	}
	return wraps
}

// sealedForKeys returns a barrier over base that was sealed for keys, holds
// the record "k" and is sealed again.
func sealedForKeys(t *testing.T, base StorageBackend, keys ...*ownerKeyTestKey) (*StorageBarrier, *mockAuditLogger) {
	t.Helper()
	ctx := context.Background()
	b, audit := newOwnerKeyTestBarrier(t, base)
	s := beginOwnerKeyTestSeal(t, b)
	if err := s.Finish(ctx, wrapsOf(t, s, keys...)); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := b.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return b, audit
}

// recover begins an open with k and returns the root key, as the client gives
// it back, the wrap it opened and the next one.
func (k *ownerKeyTestKey) recover(t *testing.T, b *StorageBarrier) (rootKey *secure.Buffer, opened, next OwnerKeyWrap, err error) {
	t.Helper()
	opening, err := b.BeginOwnerKeyOpen(context.Background(), k.entry, ownerKeyTestAlgorithms)
	if err != nil {
		return nil, OwnerKeyWrap{}, OwnerKeyWrap{}, err
	}
	key, err := k.open(t, opening.Wrap, ownerKeyTestBarrier, ownerKeyTestNode, k.entry)
	if err != nil {
		return nil, OwnerKeyWrap{}, OwnerKeyWrap{}, err
	}
	next = k.wrap(t, key, opening.NextAlgorithms, ownerKeyTestBarrier, ownerKeyTestNode)
	return ownerKeyTestBuffer(t, key), opening.Wrap, next, nil
}

func (k *ownerKeyTestKey) openBarrier(t *testing.T, b *StorageBarrier) error {
	t.Helper()
	rootKey, opened, next, err := k.recover(t, b)
	if err != nil {
		return err
	}
	return b.FinishOwnerKeyOpen(context.Background(), rootKey, opened, next)
}

// ownerKeyTestBuffer moves key to protected memory.
func ownerKeyTestBuffer(t *testing.T, key []byte) *secure.Buffer {
	t.Helper()
	buf, err := secure.NewBufferFromBytes(key)
	if err != nil {
		t.Fatalf("NewBufferFromBytes: %v", err)
	}
	t.Cleanup(buf.Destroy)
	return buf
}

func randomOwnerKeyTestBuffer(t *testing.T, size int) *secure.Buffer {
	t.Helper()
	key := make([]byte, size)
	_, _ = rand.Read(key)
	return ownerKeyTestBuffer(t, key)
}

func wantErrorType[E error](t *testing.T, what string, err error) E {
	t.Helper()
	var want E
	if !errors.As(err, &want) {
		t.Fatalf("%s: error = %v (%T), want %T", what, err, err, want)
	}
	return want
}

func wantSealed(t *testing.T, b *StorageBarrier) {
	t.Helper()
	if !b.IsSealed() {
		t.Fatal("the barrier is open, want it sealed")
	}
}

func wantOpenWithRecord(t *testing.T, b *StorageBarrier) {
	t.Helper()
	got, err := b.Get(context.Background(), "k")
	if err != nil {
		t.Fatalf("Get after the open: %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("record = %q, want %q", got, "v")
	}
}

// TestOwnerKey_EachEntryOpens seals a barrier for two entries and opens it with
// each of them, repeatedly and from a fresh process.
func TestOwnerKey_EachEntryOpens(t *testing.T) {
	parallelUnderFIPS(t)
	base := NewMemoryBackend()
	first, second := newOwnerKeyTestKey("first"), newOwnerKeyTestKey("second")
	b, _ := sealedForKeys(t, base, first, second)
	for i, k := range []*ownerKeyTestKey{first, second, first, second} {
		if i == 2 {
			b, _ = newOwnerKeyTestBarrier(t, base) // the node restarted
		}
		if err := k.openBarrier(t, b); err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		wantOpenWithRecord(t, b)
		if got := b.ActiveStrategy(); got != StrategyOwnerKey {
			t.Fatalf("open %d: active strategy = %q, want %q", i, got, StrategyOwnerKey)
		}
		if err := b.Seal(); err != nil {
			t.Fatalf("Seal %d: %v", i, err)
		}
	}
}

// TestOwnerKey_OpenSeedsInvocationCounter opens a barrier after a restart with
// a fresh invocation counter, which then counts the stored records.
func TestOwnerKey_OpenSeedsInvocationCounter(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	base := NewMemoryBackend()
	owner := newOwnerKeyTestKey("owner")
	b, _ := newOwnerKeyTestBarrier(t, base)
	s := beginOwnerKeyTestSeal(t, b)
	if err := s.Finish(ctx, wrapsOf(t, s, owner)); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	const records = 10
	for i := range records {
		if err := b.Put(ctx, fmt.Sprintf("counter-%d", i), []byte("v")); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}

	counter := NewInvocationCounter(true, 10000, 95.0)
	restarted, err := NewStorageBarrier(testLogger(), base,
		BarrierConfig{RootKeyPath: ownerKeyTestRoot, InvocationCounter: counter}, NewDeferredSoftwareStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if got := counter.Count(); got != 0 {
		t.Fatalf("a fresh counter holds %d, want 0", got)
	}
	if err := owner.openBarrier(t, restarted); err != nil {
		t.Fatalf("open after the restart: %v", err)
	}
	if got := counter.Count(); got < records {
		t.Fatalf("the counter holds %d after the open, want at least %d", got, records)
	}
}

// TestOwnerKey_HasNoRecoveryDomain tries every operation of the recovery domain
// on an owner-key barrier. Each is refused and the owner's key still opens it.
func TestOwnerKey_HasNoRecoveryDomain(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	base := NewMemoryBackend()
	owner := newOwnerKeyTestKey("owner")
	b, _ := sealedForKeys(t, base, owner)
	f := &holderFixture{t: t, b: b, dist: newCaptureDistributor(), verifier: newTestVerifier()}
	f.dist.setHolders(DomainRecovery, "r1", "r2", "r3")
	b.SetCeremonyDistributor(f.dist)
	b.SetHolderVerifier(f.verifier)
	if err := owner.openBarrier(t, b); err != nil {
		t.Fatalf("open: %v", err)
	}

	t.Run("generate", func(t *testing.T) {
		_, err := b.GenerateRecoveryKeys(ctx, 2, "")
		wantErrorType[*OwnerKeyCeremonyRequiredError](t, "GenerateRecoveryKeys", err)
		if exists, err := b.HasRecoveryKeys(ctx); err != nil || exists {
			t.Fatalf("HasRecoveryKeys = %v, %v after the refusal", exists, err)
		}
	})

	// A recovery wrap with working shares, stored past GenerateRecoveryKeys.
	rootKey, err := b.masterKeyBuffer(ctx)
	if err != nil {
		t.Fatalf("read the root key: %v", err)
	}
	defer rootKey.Destroy()
	if _, err := b.redistributeTo(ctx, b, DomainRecovery, rootKey, 2, "", nil, 0); err != nil {
		t.Fatalf("store a recovery wrap: %v", err)
	}

	t.Run("export", func(t *testing.T) {
		blob, err := b.ExportRecoveryKeyring(ctx)
		wantErrorType[*OwnerKeyCeremonyRequiredError](t, "ExportRecoveryKeyring", err)
		if blob != nil {
			t.Fatalf("a refused export returned %d bytes", len(blob))
		}
	})
	t.Run("import", func(t *testing.T) {
		blob := mutateKeyring(t, exportedRecoveryKeyring(t), func(sealed *SealedRootKey, _ *wrappedRootKey) {
			sealed.Strategy = StrategyOwnerKey
		})
		dst := newKeyringDestination(t)
		wantErrorType[*OwnerKeyCeremonyRequiredError](t, "ImportRecoveryKeyring", dst.ImportRecoveryKeyring(ctx, blob))
		assertNothingImported(t, "owner-key keyring", dst)
	})
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	t.Run("recover", func(t *testing.T) {
		restarted, _ := newOwnerKeyTestBarrier(t, base)
		restarted.SetHolderVerifier(f.verifier)
		for name, sealed := range map[string]*StorageBarrier{"same process": b, "restarted": restarted} {
			rf := &holderFixture{t: t, b: sealed, dist: f.dist, verifier: f.verifier}
			for _, holder := range []string{"r1", "r2"} {
				_, err := rf.submit(DomainRecovery, OpRecover, holder)
				wantErrorType[*OwnerKeyCeremonyRequiredError](t, name+": a recovery share", err)
			}
			wantSealed(t, sealed)
			if got := rf.openRounds(); got != 0 {
				t.Fatalf("%s: %d rounds are open after the refusals, want 0", name, got)
			}
		}
	})
	if err := owner.openBarrier(t, b); err != nil {
		t.Fatalf("the owner after the refusals: %v", err)
	}
	wantOpenWithRecord(t, b)
}

// TestOwnerKey_SealBeginsWhileShamirIsConfigured begins owner-key seals while
// another goroutine sets the barrier's Shamir configuration. The race detector
// judges it: a begin reads only the settings that never change.
func TestOwnerKey_SealBeginsWhileShamirIsConfigured(t *testing.T) {
	parallelUnderFIPS(t)
	b, _ := newOwnerKeyTestBarrier(t, NewMemoryBackend())
	var configured sync.WaitGroup
	configured.Go(func() {
		for range 50 {
			b.SetShamirConfig(&ShamirConfig{})
		}
	})
	for range 5 {
		beginOwnerKeyTestSeal(t, b).Discard()
	}
	configured.Wait()
}

// TestOwnerKey_WrongKeyOpensNothing tries every way to a sealed barrier
// without an entry's key. None opens it, writes anything or delays the owner.
func TestOwnerKey_WrongKeyOpensNothing(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	base := NewMemoryBackend()
	owner, stranger := newOwnerKeyTestKey("owner"), newOwnerKeyTestKey("stranger")
	b, _ := sealedForKeys(t, base, owner)
	before := ownerKeyTestRecords(t, base)

	if err := stranger.openBarrier(t, b); err == nil {
		t.Fatal("an entry that is not listed opened the barrier")
	} else {
		wantErrorType[*OwnerKeyNotListedError](t, "an entry that is not listed", err)
	}
	opening, err := b.BeginOwnerKeyOpen(ctx, owner.entry, ownerKeyTestAlgorithms)
	if err != nil {
		t.Fatalf("BeginOwnerKeyOpen: %v", err)
	}
	if _, err := stranger.open(t, opening.Wrap, ownerKeyTestBarrier, ownerKeyTestNode, owner.entry); err == nil {
		t.Fatal("another key opened the owner's wrap")
	}
	// More attempts than the EpochBarrier takes before it delays the next.
	for range 12 {
		rootKey := randomOwnerKeyTestBuffer(t, 32)
		next := owner.wrap(t, make([]byte, 32), opening.NextAlgorithms, ownerKeyTestBarrier, ownerKeyTestNode)
		wantErrorType[*OwnerKeyMismatchError](t, "a random root key", b.FinishOwnerKeyOpen(ctx, rootKey, opening.Wrap, next))
	}
	next := owner.wrap(t, make([]byte, 32), opening.NextAlgorithms, ownerKeyTestBarrier, ownerKeyTestNode)
	wantErrorType[*OwnerKeyMismatchError](t, "a short root key",
		b.FinishOwnerKeyOpen(ctx, randomOwnerKeyTestBuffer(t, 16), opening.Wrap, next))
	wantErrorType[*secure.NilBufferError](t, "no root key", b.FinishOwnerKeyOpen(ctx, nil, opening.Wrap, next))
	wantErrorType[*OwnerKeyCeremonyRequiredError](t, "a passphrase",
		b.Unseal(ctx, MustCredentials(ctx, []byte("a passphrase"))))
	wantErrorType[*OwnerKeyCeremonyRequiredError](t, "the strategy itself",
		b.UnsealWithStrategy(ctx, ownerKeyStrategy{}, Credentials{}))
	wantSealed(t, b)
	if after := ownerKeyTestRecords(t, base); !slices.Equal(before, after) {
		t.Fatal("a refused attempt changed what is stored")
	}
	if err := owner.openBarrier(t, b); err != nil {
		t.Fatalf("the owner after the refused attempts: %v", err)
	}
	wantOpenWithRecord(t, b)
}

// ownerKeyTestRecords returns the key records base holds.
func ownerKeyTestRecords(t *testing.T, base StorageBackend) []string {
	t.Helper()
	var records []string
	for _, key := range []string{ownerKeyTestRoot, ownerKeyTestRoot + ownerKeyPathSuffix} {
		value, err := base.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("read %s: %v", key, err)
		}
		records = append(records, string(value))
	}
	return records
}

// TestOwnerKey_WrapBoundToBarrierNodeAndEntry opens the wrap a node returns
// with the names the client expects and with any one of them changed.
func TestOwnerKey_WrapBoundToBarrierNodeAndEntry(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	k, other := newOwnerKeyTestKey("first"), newOwnerKeyTestKey("second")
	b, _ := sealedForKeys(t, NewMemoryBackend(), k)
	opening, err := b.BeginOwnerKeyOpen(ctx, k.entry, ownerKeyTestAlgorithms)
	if err != nil {
		t.Fatalf("BeginOwnerKeyOpen: %v", err)
	}
	if opening.Barrier != ownerKeyTestBarrier || opening.Node != ownerKeyTestNode || !bytes.Equal(opening.Wrap.Entry, k.entry) {
		t.Fatalf("the opening names barrier %q and node %q, want %q and %q and the entry asked for",
			opening.Barrier, opening.Node, ownerKeyTestBarrier, ownerKeyTestNode)
	}
	if _, err := k.open(t, opening.Wrap, opening.Barrier, opening.Node, opening.Wrap.Entry); err != nil {
		t.Fatalf("the wrap does not open with its own names: %v", err)
	}
	for _, tc := range []struct {
		name, barrier, node string
		entry               []byte
	}{
		{"another barrier", "tenant/other", ownerKeyTestNode, k.entry},
		{"another node", ownerKeyTestBarrier, "node-2", k.entry},
		{"another entry", ownerKeyTestBarrier, ownerKeyTestNode, other.entry},
		{"names that join to the same text", "tenant/acmen", "ode-1", k.entry},
	} {
		if _, err := k.open(t, opening.Wrap, tc.barrier, tc.node, tc.entry); err == nil {
			t.Errorf("%s: the wrap opened", tc.name)
		}
	}

	// The root key of one barrier does not open another one.
	b2, _ := sealedForKeys(t, NewMemoryBackend(), k)
	rootKey, opened, next, err := k.recover(t, b)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	wantErrorType[*OwnerKeyMismatchError](t, "the root key of another barrier", b2.FinishOwnerKeyOpen(ctx, rootKey, opened, next))
	wantSealed(t, b2)

	for _, names := range [][2]string{{"", ownerKeyTestNode}, {ownerKeyTestBarrier, ""}} {
		fresh, _ := newOwnerKeyTestBarrier(t, NewMemoryBackend())
		_, err := fresh.BeginOwnerKeySeal(ctx, names[0], names[1], ownerKeyTestAlgorithms)
		wantErrorType[*OwnerKeyRecordError](t, "a seal without a name to bind to", err)
	}
}

// TestOwnerKey_SharedVectors runs the test's own client against the vectors
// every client is tested with, so that both speak of one format.
func TestOwnerKey_SharedVectors(t *testing.T) {
	parallelUnderFIPS(t)
	raw, err := os.ReadFile(filepath.Join("..", "..", "sdk", "go", "ownerkey", "testdata", "vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Name, Secret, Salt, Barrier, Node, Entry, Algorithms, Ciphertext string
		KEK                                                              string `json:"kek"`
		AssociatedData                                                   string `json:"associated_data"`
		RootKey                                                          string `json:"root_key"`
		WrapEntry                                                        string `json:"wrap_entry"`
		Refused                                                          string `json:"refused"`
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	if len(vectors) == 0 {
		t.Fatal("no vectors")
	}
	header, err := chooseOwnerKeyAlgorithms(ownerKeyTestAlgorithms)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors {
		field := func(s string) []byte {
			out, err := hex.DecodeString(s)
			if err != nil {
				t.Fatalf("%s: %v", v.Name, err)
			}
			return out
		}
		// The client refuses these. The node stores none whose format is
		// refused; that a wrap names another entry than it was made for, only
		// the client can tell.
		if v.Refused != "" {
			w := OwnerKeyWrap{Entry: field(v.Entry), Algorithms: field(v.Algorithms), Salt: field(v.Salt), Ciphertext: field(v.Ciphertext)}
			if v.WrapEntry != "" {
				w.Entry = field(v.WrapEntry)
			}
			var invalid *OwnerKeyWrapInvalidError
			if err := w.validate(); errors.As(err, &invalid) != (v.Refused == "format") {
				t.Errorf("%s: the node's check answers %v, and the vector is refused for its %s", v.Name, err, v.Refused)
			}
			continue
		}
		if !bytes.Equal(header, field(v.Algorithms)) {
			t.Errorf("%s: the node names other algorithms than the vector", v.Name)
		}
		kek := ownerKeyTestKEK(t, field(v.Secret), field(v.Salt), v.Barrier)
		if !bytes.Equal(kek, field(v.KEK)) {
			t.Errorf("%s: another wrapping key", v.Name)
		}
		aad := ownerKeyTestAAD(header, v.Barrier, v.Node, field(v.Entry))
		if !bytes.Equal(aad, field(v.AssociatedData)) {
			t.Errorf("%s: other associated data", v.Name)
		}
		rootKey, err := ownerKeyTestAEAD(t, kek).Open(nil, nil, field(v.Ciphertext), aad)
		if err != nil || !bytes.Equal(rootKey, field(v.RootKey)) {
			t.Errorf("%s: the wrap does not open to its root key (error: %v)", v.Name, err)
		}
		w := OwnerKeyWrap{Entry: field(v.Entry), Algorithms: header, Salt: field(v.Salt), Ciphertext: field(v.Ciphertext)}
		if err := w.validate(); err != nil {
			t.Errorf("%s: the node refuses the wrap: %v", v.Name, err)
		}
	}
}

// TestOwnerKey_HeaderNamesItsAlgorithms reads the header of a seal, of a
// stored wrap and of the next one, and refuses every other header.
func TestOwnerKey_HeaderNamesItsAlgorithms(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	k := newOwnerKeyTestKey("first")
	want := algparams.Header{AEAD: "AES-256-GCM", KDF: "HKDF-SHA-256", KDFOutputLength: 32}
	check := func(what string, header []byte) {
		t.Helper()
		got, rest, err := algparams.Parse(header)
		if err != nil || len(rest) != 0 || got != want {
			t.Errorf("%s names %+v (%d bytes over, error: %v), want %+v", what, got, len(rest), err, want)
		}
	}
	b, _ := newOwnerKeyTestBarrier(t, NewMemoryBackend())
	check("the seal", beginOwnerKeyTestSeal(t, b).Algorithms())
	b, _ = sealedForKeys(t, NewMemoryBackend(), k)
	opening, err := b.BeginOwnerKeyOpen(ctx, k.entry, ownerKeyTestAlgorithms)
	if err != nil {
		t.Fatalf("BeginOwnerKeyOpen: %v", err)
	}
	check("the stored wrap", opening.Wrap.Algorithms)
	check("the next wrap", opening.NextAlgorithms)

	header := opening.NextAlgorithms
	unknown := bytes.Replace(header, []byte("AES-256-GCM"), []byte("AES-256-XYZ"), 1)
	noAEAD, err := algparams.Header{KDF: "HKDF-SHA-256", KDFOutputLength: 32}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	short, err := algparams.Header{AEAD: "AES-256-GCM", KDF: "HKDF-SHA-256", KDFOutputLength: 16}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string][]byte{
		"no header": nil, "an unknown AEAD": unknown, "no AEAD": noAEAD, "a 128-bit key": short,
		"bytes after the header": append(bytes.Clone(header), 0), "a cut header": header[:len(header)-1],
	} {
		w := k.wrap(t, make([]byte, 32), header, ownerKeyTestBarrier, ownerKeyTestNode)
		w.Algorithms = bad
		wantErrorType[*OwnerKeyWrapInvalidError](t, name, b.ReplaceOwnerKeyWrap(ctx, opening.Wrap, w))
	}
	w := k.wrap(t, make([]byte, 32), header, ownerKeyTestBarrier, ownerKeyTestNode)
	w.Algorithms = unknown
	wantErrorType[*algparams.UnsupportedAlgorithmError](t, "an unknown AEAD", b.ReplaceOwnerKeyWrap(ctx, opening.Wrap, w))

	for use, client := range map[string]OwnerKeyAlgorithms{
		"AEAD": {AEAD: []string{"AES-256-XYZ"}, KDF: ownerKeyTestAlgorithms.KDF},
		"KDF":  {AEAD: ownerKeyTestAlgorithms.AEAD},
	} {
		_, err := b.BeginOwnerKeyOpen(ctx, k.entry, client)
		if got := wantErrorType[*OwnerKeyNoCommonAlgorithmError](t, "open without a common "+use, err); got.Use != use {
			t.Errorf("the refusal names %q, want %q", got.Use, use)
		}
		fresh, _ := newOwnerKeyTestBarrier(t, NewMemoryBackend())
		_, err = fresh.BeginOwnerKeySeal(ctx, ownerKeyTestBarrier, ownerKeyTestNode, client)
		wantErrorType[*OwnerKeyNoCommonAlgorithmError](t, "seal without a common "+use, err)
	}
}

// TestOwnerKey_ReplacedWrapNoLongerOpens opens a barrier once and tries the
// used wrap and its secret again.
func TestOwnerKey_ReplacedWrapNoLongerOpens(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	base := NewMemoryBackend()
	k := newOwnerKeyTestKey("first")
	b, _ := sealedForKeys(t, base, k)
	used, err := b.BeginOwnerKeyOpen(ctx, k.entry, ownerKeyTestAlgorithms)
	if err != nil {
		t.Fatalf("BeginOwnerKeyOpen: %v", err)
	}
	if err := k.openBarrier(t, b); err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	now, err := b.BeginOwnerKeyOpen(ctx, k.entry, ownerKeyTestAlgorithms)
	if err != nil {
		t.Fatalf("BeginOwnerKeyOpen after the open: %v", err)
	}
	if bytes.Equal(now.Wrap.Salt, used.Wrap.Salt) || bytes.Equal(now.Wrap.Ciphertext, used.Wrap.Ciphertext) {
		t.Fatal("the wrap that opened the barrier is still the stored one")
	}
	// The secret the first open used is of no use for the wrap that stands now.
	kek := ownerKeyTestKEK(t, k.secret(used.Wrap.Salt), now.Wrap.Salt, ownerKeyTestBarrier)
	aad := ownerKeyTestAAD(now.Wrap.Algorithms, ownerKeyTestBarrier, ownerKeyTestNode, k.entry)
	if _, err := ownerKeyTestAEAD(t, kek).Open(nil, nil, now.Wrap.Ciphertext, aad); err == nil {
		t.Fatal("the used secret opens the new wrap")
	}
	for _, value := range ownerKeyTestRecords(t, base) {
		if bytes.Contains([]byte(value), []byte(base64.StdEncoding.EncodeToString(used.Wrap.Ciphertext))) {
			t.Fatal("the used wrap is still in a key record")
		}
	}

	// A new wrap under the used salt would keep the used secret alive.
	rootKey, opened, next, err := k.recover(t, b)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	next.Salt = now.Wrap.Salt
	wantErrorType[*OwnerKeyWrapInvalidError](t, "a new wrap under the old salt", b.FinishOwnerKeyOpen(ctx, rootKey, opened, next))
	wantSealed(t, b)
	if err := k.openBarrier(t, b); err != nil {
		t.Fatalf("open with the new wrap: %v", err)
	}
}

// TestOwnerKey_FinishIsBoundToItsBegin finishes an open after the wrap it began
// with was replaced: by another open of the same entry, and by a replacement
// between the check and the write.
func TestOwnerKey_FinishIsBoundToItsBegin(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()

	t.Run("another open in between", func(t *testing.T) {
		store := NewMemoryBackend()
		k := newOwnerKeyTestKey("first")
		b, _ := sealedForKeys(t, store, k)
		rootKey, opened, next, err := k.recover(t, b)
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		if err := k.openBarrier(t, b); err != nil {
			t.Fatalf("the open in between: %v", err)
		}
		if err := b.Seal(); err != nil {
			t.Fatal(err)
		}
		before := ownerKeyTestRecords(t, store)
		wantErrorType[*OwnerKeyWrapInvalidError](t, "a stale finish", b.FinishOwnerKeyOpen(ctx, rootKey, opened, next))
		wantSealed(t, b)
		if !slices.Equal(before, ownerKeyTestRecords(t, store)) {
			t.Fatal("a stale finish changed what is stored")
		}
		if err := k.openBarrier(t, b); err != nil {
			t.Fatalf("open after the stale finish: %v", err)
		}
	})

	t.Run("a replacement before the write", func(t *testing.T) {
		store := &ownerKeyTestStore{MemoryBackend: NewMemoryBackend()}
		k := newOwnerKeyTestKey("first")
		b, _ := sealedForKeys(t, store, k)
		rootKey, opened, next, err := k.recover(t, b)
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		otherRoot, _, between, err := k.recover(t, b)
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		otherRoot.Destroy()
		store.reset(nil, func() {
			if err := b.ReplaceOwnerKeyWrap(ctx, opened, between); err != nil {
				t.Errorf("the replacement in between: %v", err)
			}
		})
		wantErrorType[*OwnerKeyWrapInvalidError](t, "a finish after a replacement", b.FinishOwnerKeyOpen(ctx, rootKey, opened, next))
		wantSealed(t, b)
		opening, err := b.BeginOwnerKeyOpen(ctx, k.entry, ownerKeyTestAlgorithms)
		if err != nil {
			t.Fatalf("BeginOwnerKeyOpen: %v", err)
		}
		if !bytes.Equal(opening.Wrap.Salt, between.Salt) {
			t.Fatal("the replacement in between was lost")
		}
	})
}

// TestOwnerKey_ReplaceNamesTheStoredWrap replaces a wrap that is no longer the
// stored one: late, a second time, and while another replacement is under way.
func TestOwnerKey_ReplaceNamesTheStoredWrap(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()

	// prepare returns a sealed barrier, its stored wrap and two to follow it.
	prepare := func(t *testing.T) (b *StorageBarrier, store *ownerKeyTestStore, stored OwnerKeyWrap, next [2]OwnerKeyWrap) {
		t.Helper()
		store = &ownerKeyTestStore{MemoryBackend: NewMemoryBackend()}
		k := newOwnerKeyTestKey("first")
		b, _ = sealedForKeys(t, store, k)
		for i := range next {
			rootKey, opened, w, err := k.recover(t, b)
			if err != nil {
				t.Fatalf("recover: %v", err)
			}
			rootKey.Destroy()
			stored, next[i] = opened, w
		}
		return b, store, stored, next
	}
	wantStored := func(t *testing.T, b *StorageBarrier, want OwnerKeyWrap) {
		t.Helper()
		opening, err := b.BeginOwnerKeyOpen(ctx, want.Entry, ownerKeyTestAlgorithms)
		if err != nil {
			t.Fatalf("BeginOwnerKeyOpen: %v", err)
		}
		if !opening.Wrap.equal(&want) {
			t.Fatal("another wrap is stored")
		}
	}

	t.Run("late", func(t *testing.T) {
		b, _, stored, next := prepare(t)
		if err := b.ReplaceOwnerKeyWrap(ctx, stored, next[0]); err != nil {
			t.Fatalf("ReplaceOwnerKeyWrap: %v", err)
		}
		wantErrorType[*OwnerKeyWrapInvalidError](t, "a late replacement", b.ReplaceOwnerKeyWrap(ctx, stored, next[1]))
		wantStored(t, b, next[0])
	})

	t.Run("repeated", func(t *testing.T) {
		b, _, stored, next := prepare(t)
		if err := b.ReplaceOwnerKeyWrap(ctx, stored, next[0]); err != nil {
			t.Fatalf("ReplaceOwnerKeyWrap: %v", err)
		}
		if err := b.ReplaceOwnerKeyWrap(ctx, next[0], next[1]); err != nil {
			t.Fatalf("the replacement after it: %v", err)
		}
		wantErrorType[*OwnerKeyWrapInvalidError](t, "the first replacement again", b.ReplaceOwnerKeyWrap(ctx, stored, next[0]))
		wantStored(t, b, next[1])
	})

	t.Run("two at the same time", func(t *testing.T) {
		b, store, stored, next := prepare(t)
		type result struct {
			wrap OwnerKeyWrap
			err  error
		}
		results := make(chan result, len(next))
		// The one that comes to its write first has read the record; it waits
		// there until the other is done.
		var other result
		store.reset(nil, func() { other = <-results })
		var wg sync.WaitGroup
		for _, w := range next {
			wg.Go(func() { results <- result{wrap: w, err: b.ReplaceOwnerKeyWrap(ctx, stored, w)} })
		}
		wg.Wait()
		held := <-results
		if other.err != nil {
			t.Fatalf("the replacement that wrote first: %v", other.err)
		}
		wantErrorType[*OwnerKeyWrapInvalidError](t, "the replacement that wrote second", held.err)
		wantStored(t, b, other.wrap)
	})
}

// TestUnsealFromRootKey_WaitingUnsealFindsItOpen has two unseals wait for the
// root-key lock together. The one that gets it second finds the barrier open,
// whether an owner's key or a recovery opens it. The rounds are many because
// the second one runs as soon as the first gives the lock up.
func TestUnsealFromRootKey_WaitingUnsealFindsItOpen(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	k := newOwnerKeyTestKey("first")
	b, _ := sealedForKeys(t, NewMemoryBackend(), k)
	waiting := make(chan struct{}, 2)
	b.rootKeyUnsealWaiting = func() { waiting <- struct{}{} }
	const rounds = 200
	for round := range rounds {
		active := StrategyOwnerKey
		if round%2 == 1 {
			active = StrategyID("recovery")
		}
		results := make(chan error, 2)
		b.rootKeyRewrap.Lock()
		for range 2 {
			rootKey, _, _, err := k.recover(t, b)
			if err != nil {
				b.rootKeyRewrap.Unlock()
				t.Fatalf("round %d: recover: %v", round, err)
			}
			go func() { results <- b.unsealFromRootKey(ctx, rootKey, active) }()
		}
		for range 2 {
			<-waiting
		}
		b.rootKeyRewrap.Unlock()
		first, second := <-results, <-results
		if first != nil {
			first, second = second, first
		}
		if first != nil || !errors.Is(second, ErrAlreadyUnsealed) {
			t.Fatalf("round %d: the unseals returned %v and %v, want one open and %v", round, first, second, ErrAlreadyUnsealed)
		}
		wantOpenWithRecord(t, b)
		if got := b.ActiveStrategy(); got != active {
			t.Fatalf("round %d: active strategy = %q, want %q", round, got, active)
		}
		if err := b.Seal(); err != nil {
			t.Fatalf("round %d: Seal: %v", round, err)
		}
	}
}

// ownerKeyTestStore records the writes of a MemoryBackend, and fails a batch
// or runs a hook before it.
type ownerKeyTestStore struct {
	*MemoryBackend

	mu     sync.Mutex
	writes [][]string
	fail   error
	before func()
}

func (s *ownerKeyTestStore) Put(ctx context.Context, key string, data []byte) error {
	s.mu.Lock()
	s.writes = append(s.writes, []string{key})
	s.mu.Unlock()
	return s.MemoryBackend.Put(ctx, key, data)
}

func (s *ownerKeyTestStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	s.mu.Lock()
	keys := make([]string, 0, len(writes))
	for _, w := range writes {
		keys = append(keys, w.Key)
	}
	s.writes = append(s.writes, keys)
	fail, before := s.fail, s.before
	s.before = nil
	s.mu.Unlock()
	if before != nil {
		before()
	}
	if fail != nil {
		return false, fail
	}
	return s.MemoryBackend.PutAllIfAllUnchanged(ctx, guards, writes)
}

func (s *ownerKeyTestStore) reset(fail error, before func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes, s.fail, s.before = nil, fail, before
}

// TestOwnerKey_ReplaceIsOneWrite replaces a wrap over a store that records its
// writes, that fails them and that another writer changes in between.
func TestOwnerKey_ReplaceIsOneWrite(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	store := &ownerKeyTestStore{MemoryBackend: NewMemoryBackend()}
	first, second := newOwnerKeyTestKey("first"), newOwnerKeyTestKey("second")
	b, _ := sealedForKeys(t, store, first, second)
	if got, want := store.writes[0], []string{ownerKeyTestRoot, ownerKeyTestRoot + ownerKeyPathSuffix, ownerKeyTestRoot + metadataPathSuffix}; !slices.Equal(got, want) {
		t.Fatalf("the seal wrote %v first, want %v in one batch", got, want)
	}

	rootKey, opened, next, err := first.recover(t, b)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	store.reset(nil, nil)
	if err := b.ReplaceOwnerKeyWrap(ctx, opened, next); err != nil {
		t.Fatalf("ReplaceOwnerKeyWrap: %v", err)
	}
	if want := [][]string{{ownerKeyTestRoot + ownerKeyPathSuffix}}; !slices.EqualFunc(store.writes, want, slices.Equal[[]string]) {
		t.Fatalf("a replacement wrote %v, want %v", store.writes, want)
	}
	rootKey.Destroy()

	// A failed write leaves the old wrap whole and the barrier sealed.
	broken := errors.New("the disk is full")
	before := ownerKeyTestRecords(t, store)
	rootKey, opened, next, err = first.recover(t, b)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	store.reset(broken, nil)
	if err := b.FinishOwnerKeyOpen(ctx, rootKey, opened, next); !errors.Is(err, broken) {
		t.Fatalf("FinishOwnerKeyOpen over a failing store: %v, want %v", err, broken)
	}
	wantSealed(t, b)
	if !slices.Equal(before, ownerKeyTestRecords(t, store)) {
		t.Fatal("a failed replacement changed what is stored")
	}

	// A replacement of the other entry's wrap in between is kept.
	store.reset(nil, nil)
	rootKey, opened, next, err = first.recover(t, b)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	otherRoot, otherOpened, otherNext, err := second.recover(t, b)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	otherRoot.Destroy()
	store.reset(nil, func() {
		if err := b.ReplaceOwnerKeyWrap(ctx, otherOpened, otherNext); err != nil {
			t.Errorf("the replacement in between: %v", err)
		}
	})
	if err := b.FinishOwnerKeyOpen(ctx, rootKey, opened, next); err != nil {
		t.Fatalf("FinishOwnerKeyOpen: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	opening, err := b.BeginOwnerKeyOpen(ctx, second.entry, ownerKeyTestAlgorithms)
	if err != nil {
		t.Fatalf("BeginOwnerKeyOpen: %v", err)
	}
	if !bytes.Equal(opening.Wrap.Salt, otherNext.Salt) {
		t.Fatal("the replacement in between was lost")
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := b.ReplaceOwnerKeyWrap(canceled, opened, next); !errors.Is(err, context.Canceled) {
		t.Fatalf("a canceled replacement: %v, want %v", err, context.Canceled)
	}
}

// TestOwnerKey_NoSecretReachesTheNode runs a seal and two opens on a Pebble
// store, then looks for every secret in what the client sent, in the files of
// the data directory, in the log and in the audit events.
func TestOwnerKey_NoSecretReachesTheNode(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	dir := t.TempDir()
	config := pebblestore.DefaultConfig(dir)
	config.SyncWrites = true
	store, err := pebblestore.New(config)
	if err != nil {
		t.Fatalf("pebblestore.New: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = store.Close()
		}
	})
	var log bytes.Buffer
	audit := &mockAuditLogger{}
	b, err := NewStorageBarrier(slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})),
		NewStorageAdapter(store), BarrierConfig{RootKeyPath: ownerKeyTestRoot, AuditLogger: audit},
		NewDeferredSoftwareStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}

	first, second := newOwnerKeyTestKey("first"), newOwnerKeyTestKey("second")
	secrets := map[string][]byte{"the first passkey": first.key, "the second passkey": second.key}
	var sent []OwnerKeyWrap
	send := func(k *ownerKeyTestKey, w OwnerKeyWrap) {
		sent = append(sent, w)
		n := len(sent)
		secret := k.secret(w.Salt)
		secrets[fmt.Sprintf("the secret of wrap %d", n)] = secret
		secrets[fmt.Sprintf("the wrapping key of wrap %d", n)] = ownerKeyTestKEK(t, secret, w.Salt, ownerKeyTestBarrier)
	}
	s := beginOwnerKeyTestSeal(t, b)
	if err := s.WithBytes(func(rootKey []byte) error {
		secrets["the root key"] = bytes.Clone(rootKey)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wraps := wrapsOf(t, s, first, second)
	send(first, wraps[0])
	send(second, wraps[1])
	if err := s.Finish(ctx, wraps); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	for _, k := range []*ownerKeyTestKey{first, second} {
		if err := b.Seal(); err != nil {
			t.Fatal(err)
		}
		rootKey, opened, next, err := k.recover(t, b)
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		send(k, next)
		wantErrorType[*OwnerKeyMismatchError](t, "a wrong key", b.FinishOwnerKeyOpen(ctx, randomOwnerKeyTestBuffer(t, 32), opened, next))
		if err := b.FinishOwnerKeyOpen(ctx, rootKey, opened, next); err != nil {
			t.Fatalf("FinishOwnerKeyOpen: %v", err)
		}
	}
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	closed = true
	if err := store.Close(); err != nil {
		t.Fatalf("close the store: %v", err)
	}

	places := map[string][]byte{"the log": log.Bytes()}
	for name, v := range map[string]any{"a message to the node": sent, "an audit event": audit.Events()} {
		if places[name], err = json.Marshal(v); err != nil {
			t.Fatal(err)
		}
	}
	var files []byte
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		content, err := os.ReadFile(path)
		places["the file "+d.Name()] = content
		files = append(files, content...)
		return err
	}); err != nil {
		t.Fatalf("read the data directory: %v", err)
	}
	// The search finds what is there: a stored wrap.
	if !bytes.Contains(files, []byte(base64.StdEncoding.EncodeToString(sent[len(sent)-1].Ciphertext))) {
		t.Fatal("the last wrap is not found in the data directory, so a secret would not be either")
	}
	for secretName, secret := range secrets {
		for place, content := range places {
			for form, text := range map[string][]byte{
				"raw": secret, "hex": []byte(hex.EncodeToString(secret)),
				"base64":     []byte(base64.RawStdEncoding.EncodeToString(secret)),
				"base64 URL": []byte(base64.RawURLEncoding.EncodeToString(secret)),
			} {
				if bytes.Contains(content, text) {
					t.Errorf("%s holds %s (%s)", place, secretName, form)
				}
			}
		}
	}
}

// TestOwnerKey_RootKeyWipedOnEveryPath ends a seal and an open in every way
// and looks at the protected memory that held the root key.
func TestOwnerKey_RootKeyWipedOnEveryPath(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	k := newOwnerKeyTestKey("first")
	for _, tc := range []struct {
		name string
		end  func(t *testing.T, store *ownerKeyTestStore, s *OwnerKeySeal) error
		ok   bool
	}{
		{"finished", func(t *testing.T, _ *ownerKeyTestStore, s *OwnerKeySeal) error {
			return s.Finish(ctx, wrapsOf(t, s, k))
		}, true},
		{"discarded", func(_ *testing.T, _ *ownerKeyTestStore, s *OwnerKeySeal) error {
			s.Discard()
			return nil
		}, true},
		{"finished without a wrap", func(_ *testing.T, _ *ownerKeyTestStore, s *OwnerKeySeal) error {
			return s.Finish(ctx, nil)
		}, false},
		{"not stored", func(t *testing.T, store *ownerKeyTestStore, s *OwnerKeySeal) error {
			store.reset(errors.New("the disk is full"), nil)
			return s.Finish(ctx, wrapsOf(t, s, k))
		}, false},
	} {
		t.Run("seal "+tc.name, func(t *testing.T) {
			store := &ownerKeyTestStore{MemoryBackend: NewMemoryBackend()}
			b, _ := newOwnerKeyTestBarrier(t, store)
			s := beginOwnerKeyTestSeal(t, b)
			held := s.rootKey
			if !held.IsAlive() {
				t.Fatal("a seal that was begun holds no root key")
			}
			if err := tc.end(t, store, s); (err == nil) != tc.ok {
				t.Fatalf("error = %v, want success = %t", err, tc.ok)
			}
			if held.IsAlive() {
				t.Error("the root key is still in memory")
			}
			wantErrorType[*secure.NilBufferError](t, "WithBytes afterwards", s.WithBytes(func([]byte) error { return nil }))
			wantErrorType[*OwnerKeySealUsedError](t, "Finish afterwards", s.Finish(ctx, nil))
			s.Discard()
		})
	}

	for _, tc := range []struct {
		name string
		open func(t *testing.T, store *ownerKeyTestStore, b *StorageBarrier) (*secure.Buffer, error)
		ok   bool
	}{
		{"opened", func(t *testing.T, _ *ownerKeyTestStore, b *StorageBarrier) (*secure.Buffer, error) {
			rootKey, opened, next, err := k.recover(t, b)
			if err != nil {
				t.Fatal(err)
			}
			return rootKey, b.FinishOwnerKeyOpen(ctx, rootKey, opened, next)
		}, true},
		{"with a wrong key", func(t *testing.T, _ *ownerKeyTestStore, b *StorageBarrier) (*secure.Buffer, error) {
			_, opened, next, err := k.recover(t, b)
			if err != nil {
				t.Fatal(err)
			}
			wrong := randomOwnerKeyTestBuffer(t, 32)
			return wrong, b.FinishOwnerKeyOpen(ctx, wrong, opened, next)
		}, false},
		{"without a new wrap", func(t *testing.T, _ *ownerKeyTestStore, b *StorageBarrier) (*secure.Buffer, error) {
			rootKey, opened, _, err := k.recover(t, b)
			if err != nil {
				t.Fatal(err)
			}
			return rootKey, b.FinishOwnerKeyOpen(ctx, rootKey, opened, OwnerKeyWrap{})
		}, false},
		{"not stored", func(t *testing.T, store *ownerKeyTestStore, b *StorageBarrier) (*secure.Buffer, error) {
			rootKey, opened, next, err := k.recover(t, b)
			if err != nil {
				t.Fatal(err)
			}
			store.reset(errors.New("the disk is full"), nil)
			return rootKey, b.FinishOwnerKeyOpen(ctx, rootKey, opened, next)
		}, false},
		{"already open", func(t *testing.T, _ *ownerKeyTestStore, b *StorageBarrier) (*secure.Buffer, error) {
			rootKey, opened, next, err := k.recover(t, b)
			if err != nil {
				t.Fatal(err)
			}
			if err := k.openBarrier(t, b); err != nil {
				t.Fatal(err)
			}
			return rootKey, b.FinishOwnerKeyOpen(ctx, rootKey, opened, next)
		}, false},
	} {
		t.Run("open "+tc.name, func(t *testing.T) {
			store := &ownerKeyTestStore{MemoryBackend: NewMemoryBackend()}
			b, _ := sealedForKeys(t, store, k)
			rootKey, err := tc.open(t, store, b)
			if (err == nil) != tc.ok {
				t.Fatalf("error = %v, want success = %t", err, tc.ok)
			}
			if rootKey.IsAlive() {
				t.Error("the root key is still in memory")
			}
		})
	}
}

// TestOwnerKey_TermsAreOwnerCustody checks what the strategy declares: the
// owner's credential, the owner's custody, software and nothing to configure.
func TestOwnerKey_TermsAreOwnerCustody(t *testing.T) {
	parallelUnderFIPS(t)
	terms, ok := builtinStrategyTerms[StrategyOwnerKey]
	if !ok {
		t.Fatal("the owner-key strategy has no built-in terms, so it would count as held by the platform")
	}
	if terms.credential != CredentialOwnerKey || terms.custody != CustodyOwner {
		t.Errorf("terms = %s held by %s, want %s held by %s",
			terms.credential, terms.custody, CredentialOwnerKey, CustodyOwner)
	}
	if got := CredentialOwnerKey.String(); got != "owner-key" {
		t.Errorf("CredentialOwnerKey = %q, want %q", got, "owner-key")
	}
	s := ownerKeyStrategy{}
	if s.ID() != "owner-key" || s.HardwareBacked() {
		t.Errorf("strategy = %q, hardware-backed = %t, want owner-key in software", s.ID(), s.HardwareBacked())
	}
}

// TestOwnerKey_CredentialEntryPointsRefuse initializes through the entry
// points that take credentials: they would leave a barrier no one can open.
func TestOwnerKey_CredentialEntryPointsRefuse(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	base := NewMemoryBackend()
	b, err := NewStorageBarrier(testLogger(), base,
		BarrierConfig{RootKeyPath: ownerKeyTestRoot, PreferenceOrder: []StrategyID{StrategyOwnerKey}}, ownerKeyStrategy{})
	if err != nil {
		t.Fatal(err)
	}
	wantErrorType[*OwnerKeyCeremonyRequiredError](t, "Initialize", b.Initialize(ctx, Credentials{}))
	wantErrorType[*OwnerKeyCeremonyRequiredError](t, "InitializeWithStrategy",
		b.InitializeWithStrategy(ctx, ownerKeyStrategy{}, Credentials{}))
	if exists, err := base.Exists(ctx, ownerKeyTestRoot); err != nil || exists {
		t.Fatalf("a refused initialization stored a root key (exists = %t, error: %v)", exists, err)
	}
	_, err = ownerKeyStrategy{}.SealRootKey(ctx, nil, Credentials{})
	wantErrorType[*OwnerKeyCeremonyRequiredError](t, "SealRootKey", err)
	_, err = ownerKeyStrategy{}.UnsealRootKey(ctx, nil, Credentials{})
	wantErrorType[*OwnerKeyCeremonyRequiredError](t, "UnsealRootKey", err)
}

// TestOwnerKey_ImportRefused gives another node the sealed blob of an
// owner-key barrier. The blob holds no wrap, so a node that stored it could
// never be opened: nothing is stored and the node can still be sealed.
func TestOwnerKey_ImportRefused(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	first, _ := sealedForKeys(t, NewMemoryBackend(), newOwnerKeyTestKey("first"))
	blob, err := first.ExportSealedBlob(ctx)
	if err != nil {
		t.Fatalf("ExportSealedBlob: %v", err)
	}

	base := NewMemoryBackend()
	replica, _ := newOwnerKeyTestBarrier(t, base)
	wantErrorType[*OwnerKeyCeremonyRequiredError](t, "ImportSealedBlob", replica.ImportSealedBlob(ctx, blob))
	if exists, err := base.Exists(ctx, ownerKeyTestRoot); err != nil || exists {
		t.Fatalf("a refused import stored a root key (exists = %t, error: %v)", exists, err)
	}

	s := beginOwnerKeyTestSeal(t, replica)
	if err := s.Finish(ctx, wrapsOf(t, s, newOwnerKeyTestKey("replica"))); err != nil {
		t.Fatalf("Finish after a refused import: %v", err)
	}
	if replica.IsSealed() {
		t.Fatal("the replica is sealed after its own seal finished")
	}
}

// TestOwnerKey_RegistryKnowsAPersistedBarrier attaches a sealed owner-key
// barrier with the strategies of a node that does not name owner-key.
func TestOwnerKey_RegistryKnowsAPersistedBarrier(t *testing.T) {
	parallelUnderFIPS(t)
	base := NewMemoryBackend()
	sealedForKeys(t, base, newOwnerKeyTestKey("first"))
	got, err := withPersistedStrategy(context.Background(), base, ownerKeyTestRoot,
		[]SealingStrategy{NewDeferredSoftwareStrategy()})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1].ID() != StrategyOwnerKey {
		t.Fatalf("%d strategies, want the node's own and owner-key", len(got))
	}
}

// TestOwnerKey_SealRefusals gives Finish and BeginOwnerKeySeal what they do
// not store. Nothing is stored and the barrier can still be sealed.
func TestOwnerKey_SealRefusals(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	base := NewMemoryBackend()
	b, _ := newOwnerKeyTestBarrier(t, base)
	k := newOwnerKeyTestKey("first")
	for name, change := range map[string]func(OwnerKeyWrap) []OwnerKeyWrap{
		"no wrap":           func(OwnerKeyWrap) []OwnerKeyWrap { return nil },
		"one entry twice":   func(w OwnerKeyWrap) []OwnerKeyWrap { return []OwnerKeyWrap{w, w} },
		"a short entry":     func(w OwnerKeyWrap) []OwnerKeyWrap { w.Entry = w.Entry[:31]; return []OwnerKeyWrap{w} },
		"a short salt":      func(w OwnerKeyWrap) []OwnerKeyWrap { w.Salt = w.Salt[:31]; return []OwnerKeyWrap{w} },
		"a cut ciphertext":  func(w OwnerKeyWrap) []OwnerKeyWrap { w.Ciphertext = w.Ciphertext[1:]; return []OwnerKeyWrap{w} },
		"no algorithms":     func(w OwnerKeyWrap) []OwnerKeyWrap { w.Algorithms = nil; return []OwnerKeyWrap{w} },
		"seventeen entries": func(w OwnerKeyWrap) []OwnerKeyWrap { return ownerKeyTestEntries(w, 17) },
	} {
		s := beginOwnerKeyTestSeal(t, b)
		wantErrorType[*OwnerKeyWrapInvalidError](t, name, s.Finish(ctx, change(wrapsOf(t, s, k)[0])))
		if exists, err := base.Exists(ctx, ownerKeyTestRoot); err != nil || exists {
			t.Fatalf("%s: a refused seal stored a root key (exists = %t, error: %v)", name, exists, err)
		}
	}

	late := beginOwnerKeyTestSeal(t, b)
	s := beginOwnerKeyTestSeal(t, b)
	if err := s.Finish(ctx, ownerKeyTestEntries(wrapsOf(t, s, k)[0], 16)); err != nil {
		t.Fatalf("a seal for sixteen entries: %v", err)
	}
	if err := late.Finish(ctx, wrapsOf(t, late, k)); !errors.Is(err, ErrAlreadyInitialized) {
		t.Errorf("a second seal finished: %v, want %v", err, ErrAlreadyInitialized)
	}
	if _, err := b.BeginOwnerKeySeal(ctx, ownerKeyTestBarrier, ownerKeyTestNode, ownerKeyTestAlgorithms); !errors.Is(err, ErrAlreadyInitialized) {
		t.Errorf("a seal of an initialized barrier: %v, want %v", err, ErrAlreadyInitialized)
	}

	plain, _ := newOwnerKeyTestBarrier(t, NewStorageAdapter(newMockLegacyStorage()))
	_, err := plain.BeginOwnerKeySeal(ctx, ownerKeyTestBarrier, ownerKeyTestNode, ownerKeyTestAlgorithms)
	wantErrorType[*kvstore.GuardedBatchUnsupportedError](t, "a store without guarded batches", err)
}

// ownerKeyTestEntries returns n wraps like w, each for an entry of its own.
func ownerKeyTestEntries(w OwnerKeyWrap, n int) []OwnerKeyWrap {
	wraps := make([]OwnerKeyWrap, n)
	for i := range wraps {
		entry := sha256.Sum256([]byte{byte(i)})
		wraps[i] = w
		wraps[i].Entry = entry[:]
	}
	return wraps
}

// TestOwnerKey_Drop drops entries of a sealed barrier until one is left.
func TestOwnerKey_Drop(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	first, second := newOwnerKeyTestKey("first"), newOwnerKeyTestKey("second")
	b, audit := sealedForKeys(t, NewMemoryBackend(), first, second)
	rootKey, opened, next, err := second.recover(t, b)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if err := b.DropOwnerKeyWrap(ctx, second.entry); err != nil {
		t.Fatalf("DropOwnerKeyWrap: %v", err)
	}
	// An open that began before the drop does not finish after it.
	wantErrorType[*OwnerKeyNotListedError](t, "finish with a dropped entry", b.FinishOwnerKeyOpen(ctx, rootKey, opened, next))
	wantErrorType[*OwnerKeyNotListedError](t, "begin with a dropped entry", second.openBarrier(t, b))
	wantErrorType[*OwnerKeyNotListedError](t, "drop it again", b.DropOwnerKeyWrap(ctx, second.entry))
	wantErrorType[*LastOwnerKeyError](t, "drop the last entry", b.DropOwnerKeyWrap(ctx, first.entry))
	wantSealed(t, b)
	if err := first.openBarrier(t, b); err != nil {
		t.Fatalf("open with the entry that is left: %v", err)
	}
	wantOpenWithRecord(t, b)

	var got []string
	for _, e := range audit.Events() {
		if e.Action != "seal" {
			got = append(got, e.Action+" "+e.Outcome)
		}
	}
	want := []string{
		"initialize allow", "unseal allow", "drop-owner-key-wrap allow",
		"replace-owner-key-wrap deny", "unseal deny",
		"drop-owner-key-wrap deny", "drop-owner-key-wrap deny",
		"replace-owner-key-wrap allow", "unseal allow",
	}
	if !slices.Equal(got, want) {
		t.Errorf("audit events = %q, want %q", got, want)
	}
}

// TestOwnerKey_DropAndOpenAreOrdered drops an entry while an open with it
// finishes, in both orders. The drop that starts first refuses the open; the
// one that starts while the open writes its new wrap waits until the barrier is
// open.
func TestOwnerKey_DropAndOpenAreOrdered(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	first, second := newOwnerKeyTestKey("first"), newOwnerKeyTestKey("second")
	// during runs inner while outer writes the wraps, until inner has returned
	// or waits for the lock outer holds.
	during := func(t *testing.T, b *StorageBarrier, store *ownerKeyTestStore, outer, inner func() error) (outerErr, innerErr error, waited bool) {
		t.Helper()
		waiting, returned := make(chan struct{}), make(chan struct{})
		b.rootKeyUnsealWaiting = func() { close(waiting) }
		store.reset(nil, func() {
			go func() {
				defer close(returned)
				innerErr = inner()
			}()
			select {
			case <-waiting:
				waited = true
			case <-returned:
			}
		})
		outerErr = outer()
		<-returned
		return outerErr, innerErr, waited
	}

	t.Run("the open first", func(t *testing.T) {
		store := &ownerKeyTestStore{MemoryBackend: NewMemoryBackend()}
		b, _ := sealedForKeys(t, store, first, second)
		rootKey, opened, next, err := second.recover(t, b)
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		openAtDrop := false
		openErr, dropErr, waited := during(t, b, store,
			func() error { return b.FinishOwnerKeyOpen(ctx, rootKey, opened, next) },
			func() error {
				err := b.DropOwnerKeyWrap(ctx, second.entry)
				openAtDrop = !b.IsSealed()
				return err
			})
		if openErr != nil || dropErr != nil {
			t.Fatalf("open = %v, drop = %v, want both done", openErr, dropErr)
		}
		if !waited || !openAtDrop {
			t.Fatalf("the drop waited for the open: %t, returned with the barrier open: %t, want both", waited, openAtDrop)
		}
		wantOpenWithRecord(t, b)
		if err := b.Seal(); err != nil {
			t.Fatal(err)
		}
		wantErrorType[*OwnerKeyNotListedError](t, "open with the dropped entry", second.openBarrier(t, b))
	})

	t.Run("the drop first", func(t *testing.T) {
		store := &ownerKeyTestStore{MemoryBackend: NewMemoryBackend()}
		b, _ := sealedForKeys(t, store, first, second)
		rootKey, opened, next, err := second.recover(t, b)
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
		dropErr, openErr, waited := during(t, b, store,
			func() error { return b.DropOwnerKeyWrap(ctx, second.entry) },
			func() error { return b.FinishOwnerKeyOpen(ctx, rootKey, opened, next) })
		if dropErr != nil {
			t.Fatalf("DropOwnerKeyWrap: %v", dropErr)
		}
		if !waited {
			t.Fatal("the open did not wait for the drop")
		}
		wantErrorType[*OwnerKeyNotListedError](t, "finish with a dropped entry", openErr)
		wantSealed(t, b)
		if err := first.openBarrier(t, b); err != nil {
			t.Fatalf("open with the entry that is left: %v", err)
		}
		wantOpenWithRecord(t, b)
	})
}

// TestOwnerKey_RecoveryKeyringDoesNotReplaceIt offers a recovery keyring to a
// sealed owner-key barrier. It is refused before a write, every record stays as
// it was and the owner's key still opens the barrier.
func TestOwnerKey_RecoveryKeyringDoesNotReplaceIt(t *testing.T) {
	parallelUnderFIPS(t)
	store := &ownerKeyTestStore{MemoryBackend: NewMemoryBackend()}
	k := newOwnerKeyTestKey("first")
	b, _ := sealedForKeys(t, store, k)
	keyring := exportedRecoveryKeyring(t)
	before := ownerKeyTestRecords(t, store)
	store.reset(nil, nil)
	wantErrorType[*OwnerKeyCeremonyRequiredError](t, "replace an owner-key barrier",
		b.ReplaceRecoveryKeyring(context.Background(), keyring))
	if len(store.writes) != 0 {
		t.Errorf("a refused replacement wrote %v", store.writes)
	}
	if after := ownerKeyTestRecords(t, store); !slices.Equal(before, after) {
		t.Errorf("a refused replacement changed the records from %q to %q", before, after)
	}
	wantSealed(t, b)
	if err := k.openBarrier(t, b); err != nil {
		t.Fatalf("open after the refused replacement: %v", err)
	}
	wantOpenWithRecord(t, b)
}

// heldDistributor fails a distribution once the test lets it.
type heldDistributor struct {
	*captureDistributor
	reached, proceed chan struct{}
	err              error
}

func (d *heldDistributor) Distribute(context.Context, *secure.Buffer, *HolderRoster, []byte) (int, error) {
	close(d.reached)
	<-d.proceed
	return 0, d.err
}

// TestOwnerKey_SealAndARollback finishes an owner-key seal that began before a
// Shamir initialization of the same barrier, which fails and is rolled back:
// after the rollback, and while the rollback starts. Neither seal stores a
// record.
func TestOwnerKey_SealAndARollback(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	failed := errors.New("distribution failed")
	setup := func(t *testing.T) (*StorageBarrier, *ownerKeyTestStore, *heldDistributor, *OwnerKeySeal, []OwnerKeyWrap) {
		t.Helper()
		b, base, holders := newUninitializedShamirBarrier(t, 2, 3)
		mem, ok := base.(*MemoryBackend)
		if !ok {
			t.Fatal("test precondition: the fixture uses the memory backend")
		}
		store := &ownerKeyTestStore{MemoryBackend: mem}
		b.base = store
		dist := &heldDistributor{captureDistributor: holders, reached: make(chan struct{}), proceed: make(chan struct{}), err: failed}
		b.SetCeremonyDistributor(dist)
		s := beginOwnerKeyTestSeal(t, b)
		return b, store, dist, s, wrapsOf(t, s, newOwnerKeyTestKey("first"))
	}
	wantNoRecords := func(t *testing.T, b *StorageBarrier, store *ownerKeyTestStore) {
		t.Helper()
		wantSealed(t, b)
		stored, err := store.Exists(ctx, b.ownerKeyPath())
		if err != nil {
			t.Fatal(err)
		}
		if stored {
			t.Error("the seal's wraps are stored after the rollback")
		}
		assertUninitialized(t, b, store)
	}

	t.Run("after the rollback", func(t *testing.T) {
		b, store, dist, s, wraps := setup(t)
		close(dist.proceed)
		if _, err := b.InitializeShamir(ctx, ""); !errors.Is(err, failed) {
			t.Fatalf("InitializeShamir = %v, want %v", err, failed)
		}
		if err := s.Finish(ctx, wraps); !errors.Is(err, ErrRestartRequired) {
			t.Fatalf("Finish after a rollback = %v, want %v", err, ErrRestartRequired)
		}
		wantNoRecords(t, b, store)
	})

	t.Run("while the rollback starts", func(t *testing.T) {
		b, store, dist, s, wraps := setup(t)
		waiting, returned := make(chan struct{}), make(chan struct{})
		b.rootKeyUnsealWaiting = func() { close(waiting) }
		var initErr error
		go func() {
			defer close(returned)
			_, initErr = b.InitializeShamir(ctx, "")
		}()
		<-dist.reached
		// The seal has checked the barrier and is about to write: the rollback
		// runs now, as far as it can.
		store.reset(nil, func() {
			close(dist.proceed)
			select {
			case <-waiting:
			case <-returned:
			}
		})
		if err := s.Finish(ctx, wraps); !errors.Is(err, ErrAlreadyInitialized) {
			t.Errorf("Finish while a rollback starts = %v, want %v", err, ErrAlreadyInitialized)
		}
		<-returned
		if !errors.Is(initErr, failed) {
			t.Fatalf("InitializeShamir = %v, want %v", initErr, failed)
		}
		wantNoRecords(t, b, store)
	})
}

// TestOwnerKey_RefusesOtherRecords runs the owner-key operations on barriers
// that are open, have no root key, are of another strategy or whose records
// cannot be read.
func TestOwnerKey_RefusesOtherRecords(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	k := newOwnerKeyTestKey("first")
	begin := func(b *StorageBarrier) error {
		_, err := b.BeginOwnerKeyOpen(ctx, k.entry, ownerKeyTestAlgorithms)
		return err
	}

	empty, _ := newOwnerKeyTestBarrier(t, NewMemoryBackend())
	if err := begin(empty); err == nil {
		t.Error("a barrier without a root key began an open")
	}

	base := NewMemoryBackend()
	other, _ := newOwnerKeyTestBarrier(t, base)
	other.setStrategy(StrategyPassphrase, testSoftwareStrategy(t))
	if err := other.InitializeWithStrategy(ctx, testSoftwareStrategy(t), MustCredentials(ctx, []byte("test-password"))); err != nil {
		t.Fatalf("InitializeWithStrategy: %v", err)
	}
	wantErrorType[*UnsealStrategyMismatchError](t, "drop on a passphrase barrier", other.DropOwnerKeyWrap(ctx, k.entry))
	if err := other.Seal(); err != nil {
		t.Fatal(err)
	}
	wantErrorType[*UnsealStrategyMismatchError](t, "open a passphrase barrier", begin(other))

	base = NewMemoryBackend()
	b, _ := sealedForKeys(t, base, k)
	path := ownerKeyTestRoot + ownerKeyPathSuffix
	good, err := base.Get(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	for name, blob := range map[string][]byte{
		"an unreadable record": []byte("{"), "a record of another version": []byte(`{"version":2}`), "an empty record": {},
	} {
		if err := base.Put(ctx, path, blob); err != nil {
			t.Fatal(err)
		}
		wantErrorType[*OwnerKeyRecordError](t, name, begin(b))
	}
	if err := base.Delete(ctx, path); err != nil {
		t.Fatal(err)
	}
	wantErrorType[*OwnerKeyRecordError](t, "no record", begin(b))
	if err := base.Put(ctx, path, good); err != nil {
		t.Fatal(err)
	}
	if err := k.openBarrier(t, b); err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := begin(b); !errors.Is(err, ErrAlreadyUnsealed) {
		t.Errorf("begin on an open barrier: %v, want %v", err, ErrAlreadyUnsealed)
	}
}

// TestOwnerKey_ConcurrentFinishes finishes two seals and then two opens at the
// same time.
func TestOwnerKey_ConcurrentFinishes(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	base := NewMemoryBackend()
	first, second := newOwnerKeyTestKey("first"), newOwnerKeyTestKey("second")
	b, _ := newOwnerKeyTestBarrier(t, base)
	both := func(run func(i int) error) (failed []error) {
		var errs [2]error
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() { errs[i] = run(i) })
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				failed = append(failed, err)
			}
		}
		return failed
	}

	seals := []*OwnerKeySeal{beginOwnerKeyTestSeal(t, b), beginOwnerKeyTestSeal(t, b)}
	wraps := [][]OwnerKeyWrap{wrapsOf(t, seals[0], first, second), wrapsOf(t, seals[1], first, second)}
	failed := both(func(i int) error { return seals[i].Finish(ctx, wraps[i]) })
	if len(failed) != 1 || !errors.Is(failed[0], ErrAlreadyInitialized) {
		t.Fatalf("two seals at once: failures = %v, want one %v", failed, ErrAlreadyInitialized)
	}
	if err := b.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}

	keys := []*ownerKeyTestKey{first, second}
	var roots [2]*secure.Buffer
	var opens, nexts [2]OwnerKeyWrap
	for i, k := range keys {
		var err error
		if roots[i], opens[i], nexts[i], err = k.recover(t, b); err != nil {
			t.Fatalf("recover: %v", err)
		}
	}
	failed = both(func(i int) error { return b.FinishOwnerKeyOpen(ctx, roots[i], opens[i], nexts[i]) })
	if len(failed) > 1 || (len(failed) == 1 && !errors.Is(failed[0], ErrAlreadyUnsealed)) {
		t.Fatalf("two opens at once: failures = %v, want at most one %v", failed, ErrAlreadyUnsealed)
	}
	wantOpenWithRecord(t, b)
	for i, k := range keys {
		if err := b.Seal(); err != nil {
			t.Fatal(err)
		}
		if err := k.openBarrier(t, b); err != nil {
			t.Fatalf("entry %d afterwards: %v", i, err)
		}
	}
}
