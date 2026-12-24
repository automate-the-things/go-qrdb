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

package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestExemplarConfigsLoadAndValidate pins every YAML file under configs/
// against the real loader and validator, so the documented exemplars (the
// run-mode x state-machine matrix in configs/README.md) cannot silently
// drift from the config schema as it evolves. A new exemplar is covered
// automatically by being added to the directory.
func TestExemplarConfigsLoadAndValidate(t *testing.T) {
	dir := filepath.Join("..", "..", "configs")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read configs dir: %v", err)
	}

	checked := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || (!strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".yml")) {
			continue
		}
		path := filepath.Join(dir, name)
		t.Run(name, func(t *testing.T) {
			cfg, err := config.Load(path)
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
		})
		checked++
	}
	if checked == 0 {
		t.Fatal("no exemplar configs found — configs/ moved or emptied?")
	}
}

// TestExemplarStandaloneConfigsSelectNodeStore pins the engine each shipped
// standalone exemplar boots on (#923): the standalone node store follows
// storage.backend, never a databases entry, so an exemplar that named its
// engine only under databases would silently boot on the pebble default
// (the memory config would persist, the file config open a pebble store).
func TestExemplarStandaloneConfigsSelectNodeStore(t *testing.T) {
	for name, want := range map[string]string{
		"qrdb-standalone-memory.yaml": "memory",
		"qrdb-standalone-file.yaml":   "file",
		"qrdb-standalone-pebble.yaml": "pebble",
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := config.Load(filepath.Join("..", "..", "configs", name))
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if cfg.Mode != "standalone" {
				t.Fatalf("mode = %q, want standalone", cfg.Mode)
			}
			if cfg.Storage.Backend != want {
				t.Fatalf("storage.backend = %q, want %q (the standalone node store's engine)", cfg.Storage.Backend, want)
			}
		})
	}
}

// TestExemplarClusterConfigsAgreeOnMembership verifies the 3-node cluster
// exemplars declare the identical founding member set with distinct replica
// IDs — the property the per-file comments promise and a copy-paste
// operator depends on.
func TestExemplarClusterConfigsAgreeOnMembership(t *testing.T) {
	var peers []string
	seen := map[uint64]bool{}
	for i := 1; i <= 3; i++ {
		path := filepath.Join("..", "..", "configs",
			"qrdb-cluster-node"+string(rune('0'+i))+".yaml")
		cfg, err := config.Load(path)
		if err != nil {
			t.Fatalf("%s: load: %v", path, err)
		}
		if seen[cfg.Raft.ReplicaID] {
			t.Fatalf("%s: duplicate replica_id %d", path, cfg.Raft.ReplicaID)
		}
		seen[cfg.Raft.ReplicaID] = true
		peers = append(peers, cfg.Raft.Peers)
	}
	if peers[0] != peers[1] || peers[1] != peers[2] {
		t.Fatalf("cluster exemplars disagree on the founding member set: %q / %q / %q",
			peers[0], peers[1], peers[2])
	}
}
