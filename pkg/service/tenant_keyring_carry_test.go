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

package service

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
)

// keyringNode is a standalone node double that takes carried keyrings: an
// import makes the tenant's key usable, as a barrier that opens does.
type keyringNode struct {
	*standaloneNode
	held     strictTenantKeys // the keys of the barriers on the node
	arriving strictTenantKeys // the key each carried keyring turns into
	imported []string         // the tenants whose keyring was imported
	undone   []string
	onImport func(BackupUnit) error
	undoErr  error
}

func newKeyringNode(t *testing.T, arriving strictTenantKeys) *keyringNode {
	t.Helper()
	return &keyringNode{standaloneNode: newStandaloneNode(t), held: strictTenantKeys{}, arriving: arriving}
}

func (n *keyringNode) importKeyring(_ context.Context, u BackupUnit) (func(context.Context) error, error) {
	if n.onImport != nil {
		if err := n.onImport(u); err != nil {
			return nil, err
		}
	}
	if string(u.Keyring) != "sealed-"+u.TenantID {
		return nil, errors.New("not the tenant's keyring")
	}
	n.held[u.TenantID] = n.arriving[u.TenantID]
	n.imported = append(n.imported, u.TenantID)
	return func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		delete(n.held, u.TenantID)
		n.undone = append(n.undone, u.TenantID)
		return n.undoErr
	}, nil
}

func (n *keyringNode) units() *LocalUnitProvider {
	return n.provider().WithTenantKeys(n.held.key).WithTenantKeyrings(n.importKeyring)
}

// restore restores the backup id of sink onto n through units.
func (n *keyringNode) restore(ctx context.Context, t *testing.T, sink *mapSink, units StandaloneUnitProvider, opts RestoreOptions) error {
	t.Helper()
	_, err := newStandaloneService(t, units, WithBackupSink(sink)).RestoreBackup(ctx, opts)
	return err
}

// keyringBackup backs up a node on which acme and globex are strict and each
// key comes with a keyring.
func keyringBackup(t *testing.T) (*standaloneNode, *mapSink, string, strictTenantKeys) {
	t.Helper()
	src := newStandaloneNode(t, "acme", "globex")
	src.put(t, "default/s1", "sys", src.system)
	src.put(t, "default/a1", "acme", src.tenants["acme"])
	src.put(t, "default/g1", "globex", src.tenants["globex"])
	src.writeTrailFile(t, backedUpTrail)
	sink, keys := newMapSink(), strictTenantKeys{}
	for _, id := range []string{"acme", "globex"} {
		keys[id] = newTestTenantKey(t, id)
		keys[id].Keyring = []byte("sealed-" + id)
	}
	info, err := newStrictService(t, src, sink, keys).CreateBackup(context.Background(), standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	return src, sink, info.ID, keys
}

// A strict tenant's unit carries its keyring, and a node without the tenant's
// barrier takes it and then opens the unit with the tenant's own key.
func TestStandaloneTenantKeyring_RestoredOnANodeWithoutTheBarrier(t *testing.T) {
	src, sink, id, keys := keyringBackup(t)
	_, units := manifestUnits(t, newStrictService(t, src, sink, keys), id)
	for name, want := range map[string]string{"": "", "acme": "sealed-acme", "globex": "sealed-globex"} {
		if got := string(units[name].Keyring); got != want {
			t.Errorf("unit %q carries keyring %q, want %q", name, got, want)
		}
	}

	dst := newKeyringNode(t, keys)
	if err := dst.restore(context.Background(), t, sink, dst.units(), RestoreOptions{BackupID: id}); err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if got, want := dst.state(t), src.state(t); !maps.Equal(got, want) {
		t.Errorf("the restored node holds %v, want %v", got, want)
	}
	if !slices.Equal(dst.imported, []string{"acme", "globex"}) || len(dst.undone) != 0 || len(dst.held) != 2 {
		t.Errorf("imported %v, took back %v, holds %d keys; want both imported and kept", dst.imported, dst.undone, len(dst.held))
	}
}

// A keyring is imported only where it is needed: not over a key the node
// has, not for a part without the tenants, and not for a request that is
// refused anyway.
func TestStandaloneTenantKeyring_NotImportedWithoutNeed(t *testing.T) {
	ctx := context.Background()
	src, sink, id, keys := keyringBackup(t)

	holding := newKeyringNode(t, nil)
	if err := holding.restore(ctx, t, sink, holding.provider().WithTenantKeys(keys.key), RestoreOptions{BackupID: id}); err != nil {
		t.Errorf("RestoreBackup on a node that holds both keys and takes no keyring: %v", err)
	}
	if got, want := holding.state(t), src.state(t); !maps.Equal(got, want) {
		t.Errorf("the restored node holds %v, want %v", got, want)
	}

	system := newKeyringNode(t, keys)
	if err := system.restore(ctx, t, sink, system.units(), RestoreOptions{BackupID: id, Part: RestorePartSystem}); err != nil {
		t.Errorf("RestoreBackup of the system part: %v", err)
	}
	if len(system.imported) != 0 {
		t.Errorf("a restore of the system part imported %v", system.imported)
	}

	plaintext := newKeyringNode(t, keys)
	var refused *BackupStrictTenantPlaintextError
	if err := plaintext.restore(ctx, t, sink, plaintext.units(), RestoreOptions{BackupID: id, AllowPlaintext: true}); !errors.As(err, &refused) || len(plaintext.imported) != 0 {
		t.Errorf("RestoreBackup that opts in to plaintext = %v after importing %v, want it refused first", err, plaintext.imported)
	}

	full := newKeyringNode(t, keys)
	full.put(t, "default/s1", "live", full.system)
	var notEmpty *RestoreTargetNotEmptyError
	if err := full.restore(ctx, t, sink, full.units(), RestoreOptions{BackupID: id}); !errors.As(err, &notEmpty) || len(full.imported) != 0 {
		t.Errorf("RestoreBackup onto a node with data = %v after importing %v, want it refused first", err, full.imported)
	}
}

// failingRestore refuses the import of one unit.
type failingRestore struct {
	*LocalUnitProvider
	tenantID string
	err      error
}

func (p failingRestore) RestoreUnit(ctx context.Context, u BackupUnit, data []byte) error {
	if u.TenantID == p.tenantID {
		return p.err
	}
	return p.LocalUnitProvider.RestoreUnit(ctx, u, data)
}

// A restore that is refused after an import takes the import back, also when
// its context was cancelled, unless the tenant's unit was restored.
func TestStandaloneTenantKeyring_RefusedRestoreTakesTheImportBack(t *testing.T) {
	_, sink, id, keys := keyringBackup(t)
	boom := errors.New("boom")
	for name, tc := range map[string]struct {
		setup  func(n *keyringNode, cancel context.CancelFunc) StandaloneUnitProvider
		want   error
		undone []string
		dirty  bool
	}{
		"the next import fails": {
			setup: func(n *keyringNode, _ context.CancelFunc) StandaloneUnitProvider {
				n.onImport = func(u BackupUnit) error {
					if u.TenantID == "globex" {
						return boom
					}
					return nil
				}
				return n.units()
			},
			want: boom, undone: []string{"acme"},
		},
		"the keyring brings another key": {
			setup: func(n *keyringNode, _ context.CancelFunc) StandaloneUnitProvider {
				n.arriving = strictTenantKeys{"acme": keys["acme"], "globex": newTestTenantKey(t, "globex")}
				return n.units()
			},
			undone: []string{"acme", "globex"},
		},
		"the request is cancelled": {
			setup: func(n *keyringNode, cancel context.CancelFunc) StandaloneUnitProvider {
				n.onImport = func(BackupUnit) error { cancel(); return nil }
				return n.units()
			},
			want: context.Canceled, undone: []string{"acme", "globex"},
		},
		"the unit's import fails": {
			setup: func(n *keyringNode, _ context.CancelFunc) StandaloneUnitProvider {
				return failingRestore{LocalUnitProvider: n.units(), tenantID: "globex", err: boom}
			},
			want: boom, undone: []string{"globex"}, dirty: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n := newKeyringNode(t, keys)
			before := n.state(t)
			err := n.restore(ctx, t, sink, tc.setup(n, cancel), RestoreOptions{BackupID: id})
			if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Errorf("RestoreBackup = %v, want %v", err, tc.want)
			}
			if !slices.Equal(n.undone, tc.undone) {
				t.Errorf("took back %v, want %v", n.undone, tc.undone)
			}
			if after := n.state(t); !tc.dirty && !maps.Equal(after, before) {
				t.Errorf("the refused restore left %v", after)
			}
		})
	}

	n := newKeyringNode(t, keys)
	n.undoErr = errors.New("still registered")
	err := n.restore(context.Background(), t, sink, failingRestore{LocalUnitProvider: n.units(), tenantID: "acme", err: boom}, RestoreOptions{BackupID: id})
	if !errors.Is(err, boom) || !errors.Is(err, n.undoErr) || !strings.Contains(err.Error(), "take back the imported keyring of tenant acme") {
		t.Errorf("RestoreBackup whose undo fails = %v, want both errors", err)
	}
}

// onlyUnits hides that a provider can take keyrings.
type onlyUnits struct{ StandaloneUnitProvider }

// A keyring that the node cannot take refuses the restore: it is not left out.
func TestStandaloneTenantKeyring_RefusedWhereItCannotBeImported(t *testing.T) {
	ctx := context.Background()
	_, sink, id, _ := keyringBackup(t)
	n := newKeyringNode(t, nil)
	before := n.state(t)
	for name, units := range map[string]StandaloneUnitProvider{
		"no import":        n.provider().WithTenantKeys(n.held.key),
		"another provider": onlyUnits{n.units()},
	} {
		if err := n.restore(ctx, t, sink, units, RestoreOptions{BackupID: id}); !tenantKeyUnavailable(err) || !errors.Is(err, errNoKeyringImport) {
			t.Errorf("%s: RestoreBackup = %v, want acme's keyring refused", name, err)
		}
	}
	if after := n.state(t); !maps.Equal(after, before) {
		t.Errorf("the refused restores left %v", after)
	}

	p := n.units()
	if _, err := p.ImportTenantKeyring(ctx, BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}); !tenantKeyUnavailable(err) || !errors.Is(err, errEmptyKeyring) {
		t.Errorf("ImportTenantKeyring without a keyring = %v, want it refused", err)
	}
	for _, u := range []BackupUnit{{Kind: BackupUnitSystem, Keyring: []byte("k")}, {Kind: BackupUnitTenant, Keyring: []byte("k")}} {
		if _, err := p.ImportTenantKeyring(ctx, u); err == nil {
			t.Errorf("ImportTenantKeyring of %+v succeeded", u)
		}
	}
	// The error of an import names the tenant once, and keeps its cause.
	if _, err := p.ImportTenantKeyring(ctx, BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Keyring: []byte("sealed-globex")}); !tenantKeyUnavailable(err) {
		t.Errorf("ImportTenantKeyring of another tenant's keyring = %v, want it refused", err)
	}
	typed := &BackupTenantKeyUnavailableError{TenantID: "acme", Err: errCaptureFault}
	n.onImport = func(BackupUnit) error { return typed }
	if _, err := p.ImportTenantKeyring(ctx, BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Keyring: []byte("k")}); err != error(typed) {
		t.Errorf("ImportTenantKeyring = %v, want the import's own error", err)
	}
	if len(n.imported) != 0 {
		t.Errorf("imported %v", n.imported)
	}
}

// A manifest with a keyring where none belongs is refused before any import.
func TestStandaloneTenantKeyring_MisplacedKeyringRefused(t *testing.T) {
	for name, edit := range map[string]func(*backupManifest){
		"on the system unit": func(m *backupManifest) {
			for i := range m.Units {
				if m.Units[i].Kind == BackupUnitSystem {
					m.Units[i].Keyring = []byte("k")
				}
			}
		},
		"on a unit under the operator's key": func(m *backupManifest) {
			for i := range m.Units {
				m.Units[i].KeyHolder = ""
			}
		},
		"a raft backup's": func(m *backupManifest) { m.Tenants = []RaftTenantKeyring{raftKeyring("acme")} },
	} {
		_, sink, id, keys := keyringBackup(t)
		sink.editManifest(t, id, edit)
		n := newKeyringNode(t, keys)
		var invalid *BackupManifestInvalidError
		if err := n.restore(context.Background(), t, sink, n.units(), RestoreOptions{BackupID: id}); !errors.As(err, &invalid) || len(n.imported) != 0 {
			t.Errorf("%s: RestoreBackup = %v after importing %v, want the manifest refused", name, err, n.imported)
		}
	}
}

// raftKeyring returns a keyring of the right form for the tenant id.
func raftKeyring(id string) RaftTenantKeyring {
	return RaftTenantKeyring{TenantID: id, Keyring: []byte(`{"version":1,"sealed":{"t":"` + id + `"},"recovery":{"t":1}}`)}
}

// A keyring that no node could install refuses the backup, and a backup that
// holds one refuses to give any keyring.
func TestBackupService_UnusableRaftKeyringRefused(t *testing.T) {
	ctx := context.Background()
	opts := BackupOptions{Destination: "/backups/raft-keyrings", KeyRef: writeTestKeyFile(t, 0x51)}
	for name, tc := range map[string]struct {
		keyrings []RaftTenantKeyring
		want     error
	}{
		"empty":     {[]RaftTenantKeyring{{TenantID: "auto"}}, errEmptyKeyring},
		"damaged":   {[]RaftTenantKeyring{{TenantID: "auto", Keyring: []byte("{")}}, errDamagedKeyring},
		"twice":     {[]RaftTenantKeyring{raftKeyring("auto"), raftKeyring("auto")}, errKeyringTwice},
		"no tenant": {[]RaftTenantKeyring{raftKeyring("")}, errKeyringNoTenant},
	} {
		svc := mustNewBackupService(t, newMockSnapshotProvider(), WithRaftTenantKeyrings(fakeRaftKeyrings{out: tc.keyrings})).(*BackupService)
		if info, err := svc.CreateBackup(ctx, opts); !errors.Is(err, tc.want) || info == nil || info.Status != BackupStatusFailed {
			t.Errorf("%s: CreateBackup = %+v, %v; want failed with %v", name, info, err, tc.want)
		}

		sink := newMapSink()
		svc = mustNewBackupService(t, newMockSnapshotProvider(), WithBackupSink(sink)).(*BackupService)
		info, err := svc.CreateBackup(ctx, opts)
		if err != nil {
			t.Fatalf("CreateBackup: %v", err)
		}
		sink.editManifest(t, info.ID, func(m *backupManifest) { m.Tenants = tc.keyrings })
		if got, err := svc.CarriedTenantKeyrings(ctx, info.ID, ""); !errors.Is(err, tc.want) || got != nil {
			t.Errorf("%s: CarriedTenantKeyrings = %+v, %v; want %v", name, got, err, tc.want)
		}
	}
}

// Whatever keeps the carried keyrings from being read is an error, not a
// backup without keyrings.
func TestBackupService_CarriedTenantKeyringsRefusals(t *testing.T) {
	ctx := context.Background()
	svc := mustNewBackupService(t, newMockSnapshotProvider(), WithRaftTenantKeyrings(fakeRaftKeyrings{out: []RaftTenantKeyring{raftKeyring("auto")}})).(*BackupService)
	info, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/raft-keyrings", KeyRef: writeTestKeyFile(t, 0x51)})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	var emptyID *BackupEmptyIDError
	if _, err := svc.CarriedTenantKeyrings(ctx, "", ""); !errors.As(err, &emptyID) {
		t.Errorf("CarriedTenantKeyrings without an id = %v", err)
	}
	if _, err := svc.CarriedTenantKeyrings(ctx, info.ID, writeTestKeyFile(t, 0x52)); err == nil {
		t.Error("CarriedTenantKeyrings under another key succeeded")
	}
	svc.mu.Lock()
	svc.backups[info.ID].envelope = nil
	svc.mu.Unlock()
	var mismatch *BackupMetadataMismatchError
	if got, err := svc.CarriedTenantKeyrings(ctx, info.ID, ""); !errors.As(err, &mismatch) {
		t.Errorf("CarriedTenantKeyrings with the envelope gone = %+v, %v; want a mismatch", got, err)
	}

	_, sink, id, _ := keyringBackup(t)
	raft := mustNewBackupService(t, newMockSnapshotProvider(), WithBackupSink(sink)).(*BackupService)
	var mode *BackupRunModeMismatchError
	if _, err := raft.CarriedTenantKeyrings(ctx, id, ""); !errors.As(err, &mode) {
		t.Errorf("CarriedTenantKeyrings of a standalone backup = %v, want its run mode refused", err)
	}
}
