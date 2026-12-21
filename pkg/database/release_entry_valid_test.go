package database

import (
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func TestManager_ConfiguredBackend(t *testing.T) {
	var nilManager *Manager
	if got := nilManager.ConfiguredBackend(); got != "" {
		t.Fatalf("nil manager ConfiguredBackend = %q, want empty", got)
	}
	m := newCatalogManager(slog.Default(), t.TempDir(), WithDefaults(Defaults{Backend: BackendPebble}))
	t.Cleanup(func() { _ = m.Close() })
	if got := m.ConfiguredBackend(); got != BackendPebble {
		t.Fatalf("ConfiguredBackend = %q, want %q", got, BackendPebble)
	}
}

// TestManager_ValidReleaseEntry: a release ledger entry is replayed only
// when it names an objstore database, its file name matches its
// incarnation, and it sits at the path its tenant and name give it.
func TestManager_ValidReleaseEntry(t *testing.T) {
	m := newCatalogManager(slog.Default(), t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	obj := &DatabaseObjstoreConfig{}
	at := func(tenant, name, file string) string {
		return m.releaseEntryPath(tenantid.Normalize(tenant), name, file)
	}
	hashed, err := releaseEntryFile("Inc-1")
	if err != nil {
		t.Fatalf("releaseEntryFile: %v", err)
	}
	cases := []struct {
		name  string
		entry releaseEntry
		path  string
		file  string
		want  bool
	}{
		{"hex incarnation", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj, Incarnation: "abc123"}, at("", "db", "abc123"), "abc123", true},
		{"tenant entry", releaseEntry{Backend: BackendObjstore, TenantID: "acme", Name: "db", Objstore: obj, Incarnation: "abc123"}, at("acme", "db", "abc123"), "abc123", true},
		{"hashed incarnation", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj, Incarnation: "Inc-1"}, at("", "db", hashed), hashed, true},
		{"no incarnation, token file", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj}, at("", "db", "-0a1b"), "-0a1b", true},
		{"no name", releaseEntry{Backend: BackendObjstore, Objstore: obj, Incarnation: "abc123"}, at("", "", "abc123"), "abc123", false},
		{"not objstore", releaseEntry{Backend: BackendPebble, Name: "db", Objstore: obj, Incarnation: "abc123"}, at("", "db", "abc123"), "abc123", false},
		{"no objstore block", releaseEntry{Backend: BackendObjstore, Name: "db", Incarnation: "abc123"}, at("", "db", "abc123"), "abc123", false},
		{"no incarnation, file not a token", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj}, at("", "db", "0a1b"), "0a1b", false},
		{"no incarnation, empty token", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj}, at("", "db", "-"), "-", false},
		{"no incarnation, token not hex", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj}, at("", "db", "-0aZz"), "-0aZz", false},
		{"file is another incarnation's", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj, Incarnation: "abc123"}, at("", "db", "def456"), "def456", false},
		{"under another name", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj, Incarnation: "abc123"}, at("", "other", "abc123"), "abc123", false},
		{"under another tenant", releaseEntry{Backend: BackendObjstore, TenantID: "acme", Name: "db", Objstore: obj, Incarnation: "abc123"}, at("globex", "db", "abc123"), "abc123", false},
		{"unclean path to the right place", releaseEntry{Backend: BackendObjstore, Name: "db", Objstore: obj, Incarnation: "abc123"}, at("", "db", "abc123") + "/x/..", "abc123", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := m.validReleaseEntry(tc.entry, tc.path, tc.file); got != tc.want {
				t.Fatalf("validReleaseEntry = %v, want %v", got, tc.want)
			}
		})
	}
}
