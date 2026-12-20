package database

import (
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestBindingRoot_DefaultDataDirResolvesUnderThisNodesRoot pins that a
// data_dir recorded as the creating node's default is not taken as an
// operator path: each node resolves the default under its own root, for a
// tenant-root isolation (where the creator's path lies outside this node's
// tenant root) and for a node-root one alike. An operator-set data_dir is
// still honored or checked.
func TestBindingRoot_DefaultDataDirResolvesUnderThisNodesRoot(t *testing.T) {
	creator := filepath.Join(t.TempDir(), "creator", "tenants", "acme", "databases", "orders")
	nodeDir := t.TempDir()
	peerRoot := filepath.Join(t.TempDir(), "pool", "acme")

	cases := []struct {
		name      string
		isolation tenant.IsolationType
		dataRoot  string
		want      string
	}{
		{"volume", tenant.IsolationVolume, peerRoot, filepath.Join(peerRoot, "databases", "orders")},
		{"prefix", tenant.IsolationPrefix, "", filepath.Join(nodeDir, "tenants", "acme", "databases", "orders")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &DatabaseConfig{Name: "orders", Backend: BackendPebble, DataDir: creator, DataDirDefault: true}
			b, err := ResolveBinding(cfg, BindingTenant{ID: "acme", Isolation: tc.isolation, DataRoot: tc.dataRoot},
				BindingNode{DataDir: nodeDir})
			if err != nil {
				t.Fatalf("ResolveBinding(default data_dir) error = %v", err)
			}
			if b.DataRoot != tc.want {
				t.Fatalf("DataRoot = %q, want %q", b.DataRoot, tc.want)
			}

			cfg.DataDirDefault = false
			b, err = ResolveBinding(cfg, BindingTenant{ID: "acme", Isolation: tc.isolation, DataRoot: tc.dataRoot},
				BindingNode{DataDir: nodeDir})
			if tc.isolation == tenant.IsolationVolume {
				if err == nil {
					t.Fatalf("ResolveBinding(operator data_dir outside tenant root) = %q, want refusal", b.DataRoot)
				}
				return
			}
			if err != nil || b.DataRoot != creator {
				t.Fatalf("ResolveBinding(operator data_dir) = (%v, %v), want %q", b, err, creator)
			}
		})
	}
}
