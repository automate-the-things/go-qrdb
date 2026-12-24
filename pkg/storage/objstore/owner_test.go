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

package objstore

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNew_OwnerClaimsNamespace drives WithOwner through New: the first owner
// claims the provider namespace, the same owner reopens it, and a different
// owner is refused with *NamespaceOwnedError.
func TestNew_OwnerClaimsNamespace(t *testing.T) {
	settings := map[string]string{"path": t.TempDir()}

	first, err := New("local", settings, WithOwner("db-a"))
	require.NoError(t, err)
	require.NoError(t, first.Close())

	tests := []struct {
		name    string
		owner   string
		wantErr bool
	}{
		{name: "same owner reopens", owner: "db-a"},
		{name: "no owner skips the claim", owner: ""},
		{name: "other owner refused", owner: "db-b", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e, err := New("local", settings, WithOwner(tc.owner))
			if !tc.wantErr {
				require.NoError(t, err)
				require.NoError(t, e.Close())
				return
			}
			var owned *NamespaceOwnedError
			require.True(t, errors.As(err, &owned), "got %v", err)
			assert.Equal(t, "local", owned.Provider)
			assert.Equal(t, "db-a", owned.Owner)
			assert.Equal(t, "db-b", owned.Want)
			assert.Contains(t, owned.Error(), "db-a")
			assert.Contains(t, owned.Error(), "db-b")
		})
	}
}

// TestEngine_ReleaseClaim pins what a failed create gives back: a namespace
// this open claimed new is released whole; on a namespace that already held
// data only the owner marker this open wrote goes, the data and the format
// marker stay; a namespace this open did not claim is left alone.
func TestEngine_ReleaseClaim(t *testing.T) {
	open := func(t *testing.T, path, owner string) *Engine {
		t.Helper()
		e, err := New("local", map[string]string{"path": path}, WithOwner(owner))
		require.NoError(t, err)
		t.Cleanup(func() { _ = e.Close() })
		return e
	}
	objects := func(t *testing.T, e *Engine) []string {
		t.Helper()
		names, err := e.store.List("")
		require.NoError(t, err)
		return names
	}
	t.Run("new namespace", func(t *testing.T) {
		e := open(t, t.TempDir(), "db-a")
		require.NoError(t, e.ReleaseClaim())
		assert.Empty(t, objects(t, e))
	})
	t.Run("reopen by the same owner", func(t *testing.T) {
		path := t.TempDir()
		first := open(t, path, "db-a")
		require.NoError(t, first.Close())
		e := open(t, path, "db-a")
		require.NoError(t, e.ReleaseClaim())
		assert.Contains(t, objects(t, e), ownerMarkerName)
	})
	t.Run("marker naming another owner", func(t *testing.T) {
		e := open(t, t.TempDir(), "db-a")
		require.NoError(t, e.store.Put(ownerMarkerName, strings.NewReader("db-b")))
		require.NoError(t, e.ReleaseClaim())
		rc, err := e.store.Get(ownerMarkerName)
		require.NoError(t, err)
		found, err := io.ReadAll(rc)
		require.NoError(t, rc.Close())
		require.NoError(t, err)
		assert.Equal(t, "db-b", string(found))
	})
	t.Run("unowned open", func(t *testing.T) {
		e := open(t, t.TempDir(), "")
		require.NoError(t, e.Set([]byte("k"), []byte("v")))
		before := objects(t, e)
		require.NoError(t, e.ReleaseClaim())
		assert.Equal(t, before, objects(t, e))
	})
}

// TestClaimOwner_ProviderFaults covers the provider failures on the claim:
// the marker read, the marker body and the marker write.
func TestClaimOwner_ProviderFaults(t *testing.T) {
	t.Run("marker read fails on a present marker", func(t *testing.T) {
		e, fs := newFaultEngine(t)
		require.NoError(t, e.claimOwner("db-a", nil))
		fs.getFails[ownerMarkerName] = true
		assert.ErrorIs(t, e.claimOwner("db-b", nil), errProvider)
	})
	t.Run("marker read and exists probe both fail", func(t *testing.T) {
		e, fs := newFaultEngine(t)
		fs.getFails[ownerMarkerName] = true
		fs.existsFails = true
		assert.ErrorIs(t, e.claimOwner("db-a", nil), errProvider)
	})
	t.Run("plain error on an absent marker claims", func(t *testing.T) {
		e, fs := newFaultEngine(t)
		fs.getFails[ownerMarkerName] = true
		require.NoError(t, e.claimOwner("db-a", nil), "the probe finds no marker, so the namespace is unowned")
		fs.getFails[ownerMarkerName] = false
		owned, err := ownerMarkerNames(fs, "db-a")
		require.NoError(t, err)
		assert.True(t, owned)
	})
	t.Run("marker body unreadable", func(t *testing.T) {
		e, fs := newFaultEngine(t)
		require.NoError(t, e.claimOwner("db-a", nil))
		fs.readFails[ownerMarkerName] = true
		assert.ErrorIs(t, e.claimOwner("db-a", nil), errProvider)
	})
	t.Run("claim is idempotent", func(t *testing.T) {
		e, _ := newFaultEngine(t)
		require.NoError(t, e.claimOwner("db-a", nil))
		require.NoError(t, e.claimOwner("db-a", nil))
		var owned *NamespaceOwnedError
		assert.True(t, errors.As(e.claimOwner("db-b", nil), &owned))
	})
}

// claimUndoStore is a shared in-memory bucket whose journal read and owner
// marker delete fail while armed: an open whose claim landed and whose
// journal recovery then failed, and the undo of that claim.
type claimUndoStore struct {
	objcommon.Storage
	journalGetFails          *atomic.Bool
	ownerDeleteFails         *atomic.Bool
	ownerPutCommitsThenFails *atomic.Bool
}

// Put of the owner marker, while ownerPutCommitsThenFails is armed, writes
// through to the bucket and then fails, as a provider that stores the object
// before it errors (or a remote PUT whose response is lost) does.
func (s claimUndoStore) Put(name string, r io.Reader) error {
	if err := s.Storage.Put(name, r); err != nil {
		return err
	}
	if name == ownerMarkerName && s.ownerPutCommitsThenFails.Load() {
		return errProvider
	}
	return nil
}

func (s claimUndoStore) Get(name string) (io.ReadCloser, error) {
	if name == journalName && s.journalGetFails.Load() {
		return nil, errProvider
	}
	return s.Storage.Get(name)
}

// Exists fails on the journal alongside Get: a provider that cannot serve
// the journal cannot say it is absent either, so the open must not read the
// fault as a missing journal (missingIn).
func (s claimUndoStore) Exists(ctx context.Context, name string) (bool, error) {
	if name == journalName && s.journalGetFails.Load() {
		return false, errProvider
	}
	return s.Storage.Exists(ctx, name)
}

func (s claimUndoStore) Delete(name string) error {
	if name == ownerMarkerName && s.ownerDeleteFails.Load() {
		return errProvider
	}
	return s.Storage.Delete(name)
}

// claimUndoProvider registers a provider over claimUndoStore and returns its
// name, the raw bucket opener and the two fault switches.
func claimUndoProvider(t *testing.T) (string, func(bucket string) objcommon.Storage, *atomic.Bool, *atomic.Bool, *atomic.Bool) {
	t.Helper()
	var journalGetFails, ownerDeleteFails, ownerPutCommitsThenFails atomic.Bool
	shared := sharedBucketCreator()
	provider := "owner-test-claim-undo-" + strings.ReplaceAll(t.Name(), "/", "-")
	require.NoError(t, RegisterProvider(provider, ProviderCredentials{},
		func(settings map[string]string, creds objcommon.Credentials) (objcommon.Storage, error) {
			inner, err := shared(settings, creds)
			if err != nil {
				return nil, err
			}
			return claimUndoStore{Storage: inner, journalGetFails: &journalGetFails, ownerDeleteFails: &ownerDeleteFails,
				ownerPutCommitsThenFails: &ownerPutCommitsThenFails}, nil
		}))
	raw := func(bucket string) objcommon.Storage {
		s, err := shared(map[string]string{"bucket": bucket}, objcommon.Credentials{})
		require.NoError(t, err)
		return s
	}
	return provider, raw, &journalGetFails, &ownerDeleteFails, &ownerPutCommitsThenFails
}

func bucketNames(t *testing.T, s objcommon.Storage) []string {
	t.Helper()
	names, err := s.List("")
	require.NoError(t, err)
	return names
}

// TestNew_JournalRecoveryFailureReleasesClaim: an open that claimed its
// namespace and then failed (journal recovery) gives the claim back, as
// ReleaseClaim does: a fresh namespace whole, and on data already there only
// the owner marker it wrote.
func TestNew_JournalRecoveryFailureReleasesClaim(t *testing.T) {
	t.Run("fresh namespace", func(t *testing.T) {
		provider, raw, journalGetFails, _, _ := claimUndoProvider(t)
		settings := map[string]string{"bucket": "fresh"}
		journalGetFails.Store(true)
		_, err := New(provider, settings, WithOwner("db-a"))
		require.ErrorIs(t, err, errProvider)
		assert.Empty(t, bucketNames(t, raw("fresh")), "the failed open left objects")
		journalGetFails.Store(false)
		e, err := New(provider, settings, WithOwner("db-b"))
		require.NoError(t, err, "another owner is refused a namespace no database holds")
		require.NoError(t, e.Close())
	})
	t.Run("pre-existing data is refused before the journal is read", func(t *testing.T) {
		provider, raw, journalGetFails, _, _ := claimUndoProvider(t)
		settings := map[string]string{"bucket": "used"}
		unowned, err := New(provider, settings)
		require.NoError(t, err)
		require.NoError(t, unowned.Set([]byte("k"), []byte("v")))
		require.NoError(t, unowned.Close())
		before := bucketNames(t, raw("used"))
		journalGetFails.Store(true)
		_, err = New(provider, settings, WithOwner("db-a"))
		var refused *UnownedNamespaceError
		require.ErrorAs(t, err, &refused)
		assert.ElementsMatch(t, before, bucketNames(t, raw("used")), "the refused open writes nothing")
		assert.NotContains(t, bucketNames(t, raw("used")), ownerMarkerName)
	})
}

// TestNew_ClaimUndoFailureIsReported: when giving the claim back fails too,
// New's error is *ClaimUndoError carrying both the open's cause and the
// undo's, so the caller can record the namespace for a later release.
func TestNew_ClaimUndoFailureIsReported(t *testing.T) {
	provider, raw, journalGetFails, ownerDeleteFails, _ := claimUndoProvider(t)
	journalGetFails.Store(true)
	ownerDeleteFails.Store(true)
	_, err := New(provider, map[string]string{"bucket": "stuck"}, WithOwner("db-a"))
	var undo *ClaimUndoError
	require.ErrorAs(t, err, &undo)
	assert.ErrorIs(t, undo.Err, errProvider)
	assert.ErrorIs(t, undo.Undo, errProvider)
	assert.Contains(t, bucketNames(t, raw("stuck")), ownerMarkerName)
}

// TestNew_OwnerMarkerPutCommittedThenFailed: an owner-marker PUT that stored
// the marker and then failed must not leave the namespace reserved by an open
// that never happened. New gives the claim back as for any failed open, and a
// failed undo is a *ClaimUndoError the caller records for a later release.
func TestNew_OwnerMarkerPutCommittedThenFailed(t *testing.T) {
	t.Run("fresh namespace", func(t *testing.T) {
		provider, raw, _, _, putFails := claimUndoProvider(t)
		settings := map[string]string{"bucket": "fresh"}
		putFails.Store(true)
		_, err := New(provider, settings, WithOwner("db-a"))
		require.ErrorIs(t, err, errProvider)
		assert.Empty(t, bucketNames(t, raw("fresh")), "the failed open left objects")
		putFails.Store(false)
		e, err := New(provider, settings, WithOwner("db-b"))
		require.NoError(t, err, "another owner is refused a namespace no database holds")
		require.NoError(t, e.Close())
	})
	t.Run("pre-existing unowned data is refused before any put", func(t *testing.T) {
		provider, raw, _, _, putFails := claimUndoProvider(t)
		settings := map[string]string{"bucket": "used"}
		unowned, err := New(provider, settings)
		require.NoError(t, err)
		require.NoError(t, unowned.Set([]byte("k"), []byte("v")))
		require.NoError(t, unowned.Close())
		before := bucketNames(t, raw("used"))
		putFails.Store(true)
		_, err = New(provider, settings, WithOwner("db-a"))
		var refused *UnownedNamespaceError
		require.ErrorAs(t, err, &refused)
		after := bucketNames(t, raw("used"))
		assert.ElementsMatch(t, before, after, "the refused open writes nothing")
		assert.NotContains(t, after, ownerMarkerName)
	})
	t.Run("undo fails too", func(t *testing.T) {
		provider, raw, _, ownerDeleteFails, putFails := claimUndoProvider(t)
		putFails.Store(true)
		ownerDeleteFails.Store(true)
		_, err := New(provider, map[string]string{"bucket": "stuck"}, WithOwner("db-a"))
		var undo *ClaimUndoError
		require.ErrorAs(t, err, &undo)
		assert.ErrorIs(t, undo.Err, errProvider)
		assert.ErrorIs(t, undo.Undo, errProvider)
		assert.Contains(t, bucketNames(t, raw("stuck")), ownerMarkerName)
	})
}

// ownerMarkerFaultStore fails a Get or a Delete of the owner marker with
// errProvider, as a provider fault does; every other call reaches the
// wrapped store.
type ownerMarkerFaultStore struct {
	objcommon.Storage
	getFails, deleteFails bool
}

func (s ownerMarkerFaultStore) Get(name string) (io.ReadCloser, error) {
	if s.getFails && name == ownerMarkerName {
		return nil, errProvider
	}
	return s.Storage.Get(name)
}

func (s ownerMarkerFaultStore) Delete(name string) error {
	if s.deleteFails && name == ownerMarkerName {
		return errProvider
	}
	return s.Storage.Delete(name)
}

// ownerMarkerEngine is an engine owned by owner on a memory store wrapped
// in faults, with the given owner marker written ("" writes none).
func ownerMarkerEngine(t *testing.T, owner, marker string, faults ownerMarkerFaultStore) *Engine {
	t.Helper()
	inner := newReclaimStore(t)
	if marker != "" {
		require.NoError(t, inner.Put(ownerMarkerName, strings.NewReader(marker)))
	}
	faults.Storage = inner
	return &Engine{store: faults, journal: newReclaimStore(t), provider: "memory", owner: owner}
}

func TestOwnerMarkerRelease(t *testing.T) {
	open := func(t *testing.T, path string) *Engine {
		t.Helper()
		e, err := New("local", map[string]string{"path": path}, WithOwner("db-a"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = e.Close() })
		return e
	}
	t.Run("own marker", func(t *testing.T) {
		e := open(t, t.TempDir())
		require.NoError(t, e.Set([]byte("k"), []byte("v")))
		before := bucketNames(t, e.store)
		require.Contains(t, before, ownerMarkerName)
		require.NoError(t, releaseOwnerMarker(e.store, "db-a"))
		after := bucketNames(t, e.store)
		assert.NotContains(t, after, ownerMarkerName)
		assert.Contains(t, after, formatMarkerName)
		assert.Len(t, after, len(before)-1, "only the owner marker is removed")
	})
	t.Run("marker naming another owner", func(t *testing.T) {
		e := open(t, t.TempDir())
		require.NoError(t, e.store.Put(ownerMarkerName, strings.NewReader("db-b")))
		require.NoError(t, releaseOwnerMarker(e.store, "db-a"))
		rc, err := e.store.Get(ownerMarkerName)
		require.NoError(t, err)
		found, err := io.ReadAll(rc)
		require.NoError(t, rc.Close())
		require.NoError(t, err)
		assert.Equal(t, "db-b", string(found))
	})
	t.Run("marker already gone", func(t *testing.T) {
		e := open(t, t.TempDir())
		require.NoError(t, releaseOwnerMarker(e.store, "db-a"))
		require.NoError(t, releaseOwnerMarker(e.store, "db-a"))
	})
	t.Run("get fault", func(t *testing.T) {
		e := ownerMarkerEngine(t, "db-a", "db-a", ownerMarkerFaultStore{getFails: true})
		assert.ErrorIs(t, releaseOwnerMarker(e.store, "db-a"), errProvider)
	})
	t.Run("delete fault", func(t *testing.T) {
		e := ownerMarkerEngine(t, "db-a", "db-a", ownerMarkerFaultStore{deleteFails: true})
		assert.ErrorIs(t, releaseOwnerMarker(e.store, "db-a"), errProvider)
	})
}

// fileTree reads every file under the given roots, by path, into a map of
// their contents; a root that does not exist adds nothing.
func fileTree(t *testing.T, roots ...string) map[string]string {
	t.Helper()
	tree := map[string]string{}
	for _, rootDir := range roots {
		root, err := os.OpenRoot(rootDir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		require.NoError(t, err)
		err = fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			body, err := root.ReadFile(rel)
			if err != nil {
				return err
			}
			tree[filepath.Join(rootDir, rel)] = string(body)
			return nil
		})
		require.NoError(t, root.Close())
		require.NoError(t, err)
	}
	return tree
}

func TestNew_OwnedOpenOfUnownedNonEmptyNamespaceRefused(t *testing.T) {
	// tree is every file of the namespace and of its journal tree, by content.
	tree := func(t *testing.T, root string) map[string]string {
		t.Helper()
		return fileTree(t, root, root+journalTreeSuffix)
	}
	ownerMarker := func(root string) string { return filepath.Join(root, ownerMarkerName) }

	t.Run("empty namespace opens and is claimed", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "objects")
		e, err := New("local", map[string]string{"path": root}, WithOwner("db-a"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = e.Close() })
		assert.True(t, e.claimed, "an empty namespace is claimed")
		assert.Equal(t, "db-a", tree(t, root)[ownerMarker(root)], "the open wrote its owner marker")
	})

	t.Run("format marker only opens and is claimed", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "objects")
		unowned, err := New("local", map[string]string{"path": root})
		require.NoError(t, err)
		require.NoError(t, unowned.Close())
		seeded := tree(t, root)
		require.Equal(t, formatVersion, seeded[filepath.Join(root, formatMarkerName)])
		require.NotContains(t, seeded, ownerMarker(root), "an unowned open writes no owner marker")

		e, err := New("local", map[string]string{"path": root}, WithOwner("db-a"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = e.Close() })
		assert.True(t, e.claimed, "a namespace holding only the format marker is empty")
		assert.Equal(t, "db-a", tree(t, root)[ownerMarker(root)])
	})

	t.Run("unowned data refused", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "objects")
		unowned, err := New("local", map[string]string{"path": root})
		require.NoError(t, err)
		require.NoError(t, unowned.Set([]byte("k"), []byte("v")))
		require.NoError(t, unowned.Close())
		before := tree(t, root)
		require.NotContains(t, before, ownerMarker(root))

		e, err := New("local", map[string]string{"path": root}, WithOwner("db-a"))
		require.Error(t, err)
		assert.Nil(t, e)
		var refused *UnownedNamespaceError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, "local", refused.Provider)
		assert.Equal(t, 1, refused.Objects, "the record, not the format marker")

		assert.Equal(t, before, tree(t, root), "the refused open writes and deletes nothing")

		// The data is still readable by the unowned open that wrote it.
		again, err := New("local", map[string]string{"path": root})
		require.NoError(t, err)
		t.Cleanup(func() { _ = again.Close() })
		got, err := again.Get([]byte("k"))
		require.NoError(t, err)
		assert.Equal(t, []byte("v"), got)
	})

	t.Run("data without a format marker refused", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "objects")
		require.NoError(t, os.MkdirAll(root, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, "foreign-object"), []byte("x"), 0o600))
		before := tree(t, root)

		_, err := New("local", map[string]string{"path": root}, WithOwner("db-a"))
		require.Error(t, err)
		assert.Equal(t, before, tree(t, root), "the refused open writes and deletes nothing")
	})
}

func TestAcceptReclaimedRemains_Rules(t *testing.T) {
	t.Run("unowned, only the owner marker", func(t *testing.T) {
		e := ownerMarkerEngine(t, "", "", ownerMarkerFaultStore{})
		assert.NoError(t, e.acceptReclaimedRemains([]string{ownerMarkerName}, ""))
	})
	t.Run("unowned, other objects", func(t *testing.T) {
		e := ownerMarkerEngine(t, "", "", ownerMarkerFaultStore{})
		var missing *FormatMarkerMissingError
		assert.ErrorAs(t, e.acceptReclaimedRemains([]string{ownerMarkerName, "x"}, ""), &missing)
	})
	t.Run("owned, no owner marker", func(t *testing.T) {
		e := ownerMarkerEngine(t, "db-a", "", ownerMarkerFaultStore{})
		var missing *FormatMarkerMissingError
		assert.ErrorAs(t, e.acceptReclaimedRemains([]string{"x"}, "db-a"), &missing)
	})
	t.Run("owner marker get fault", func(t *testing.T) {
		e := ownerMarkerEngine(t, "db-a", "db-a", ownerMarkerFaultStore{getFails: true})
		assert.ErrorIs(t, e.acceptReclaimedRemains([]string{ownerMarkerName}, "db-a"), errProvider)
	})
	t.Run("another owner's marker", func(t *testing.T) {
		e := ownerMarkerEngine(t, "db-a", "db-b", ownerMarkerFaultStore{})
		var owned *NamespaceOwnedError
		require.ErrorAs(t, e.acceptReclaimedRemains([]string{ownerMarkerName}, "db-a"), &owned)
		assert.Equal(t, "db-b", owned.Owner)
		assert.Equal(t, "db-a", owned.Want)
	})
	t.Run("own marker", func(t *testing.T) {
		e := ownerMarkerEngine(t, "db-a", "db-a", ownerMarkerFaultStore{})
		assert.NoError(t, e.acceptReclaimedRemains([]string{ownerMarkerName}, "db-a"))
	})
}

func TestOwnerErrors_Markers(t *testing.T) {
	assert.False(t, (&NamespaceInUseError{Provider: "memory", Held: "db-a", Want: "db-a"}).NamespaceOwnedByAnother())
	assert.True(t, (&NamespaceInUseError{Provider: "memory", Held: "db-a", Want: "db-b"}).NamespaceOwnedByAnother())

	owned := &NamespaceOwnedError{Provider: "memory", Owner: "db-b", Want: "db-a"}
	assert.Equal(t, `objstore: "memory" namespace is owned by "db-b", not "db-a"`, owned.Error())
	assert.True(t, owned.NamespaceOwnedByAnother())

	cause, undoCause := errors.New("open cause"), errors.New("undo cause")
	undo := &ClaimUndoError{Provider: "memory", Err: cause, Undo: undoCause}
	msg := undo.Error()
	assert.Contains(t, msg, `"memory"`)
	assert.Contains(t, msg, "open cause")
	assert.Contains(t, msg, "undo cause")
	assert.ErrorIs(t, undo, cause)
	assert.ErrorIs(t, undo, undoCause)
	assert.True(t, undo.NamespaceClaimUndoFailed())

	unownedErr := &UnownedNamespaceError{Provider: "memory", Objects: 2}
	assert.Equal(t, `objstore: "memory" namespace holds 2 object(s) and no owner marker: an owned open does not adopt data no owner recorded`, unownedErr.Error())
}
