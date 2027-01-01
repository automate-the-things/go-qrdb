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

package config

import "fmt"

// DatabaseDefaults is the node's database_defaults block
// (docs/databases/architecture.md "What stays node-level"): the values
// filled into a database record at creation when the caller left the field
// empty. They are never consulted again for that database. pkg/database
// converts it with database.DefaultsFromConfig.
type DatabaseDefaults struct {
	// Backend is the default storage backend of a new database. Empty
	// selects the run mode's default.
	Backend string `yaml:"backend,omitempty" json:"backend,omitempty" scope:"cluster" apply:"restart"`
	// Replicas is the default replication factor of a new raft database.
	// Zero selects one.
	Replicas int `yaml:"replicas,omitempty" json:"replicas,omitempty" default:"1" scope:"cluster" apply:"restart"`
	// Raft holds the raft defaults of a new raft database.
	Raft DatabaseRaftDefaults `yaml:"raft,omitempty" json:"raft,omitempty"`
}

// DatabaseRaftDefaults is the raft part of DatabaseDefaults.
type DatabaseRaftDefaults struct {
	// ClusterMode is the default cluster mode: none, local or distributed.
	// Empty selects none.
	ClusterMode string `yaml:"cluster_mode,omitempty" json:"clusterMode,omitempty" default:"none" scope:"cluster" apply:"restart"`
	// StateStorage is the default state storage of the database's group:
	// pebble, file or memory. Empty selects pebble.
	StateStorage string `yaml:"state_storage,omitempty" json:"state_storage,omitempty" default:"pebble" scope:"cluster" apply:"restart"`
}

// DatabaseDefaultsError reports an invalid database_defaults field.
type DatabaseDefaultsError struct {
	// Field is the configuration key, e.g. "database_defaults.backend".
	Field string
	// Value is the refused value.
	Value string
	// Message says what is accepted.
	Message string
}

// Error implements error.
func (e *DatabaseDefaultsError) Error() string {
	return fmt.Sprintf("config: %s %q: %s", e.Field, e.Value, e.Message)
}

// validDefaultClusterModes are the accepted database_defaults.raft.cluster_mode values.
var validDefaultClusterModes = map[string]struct{}{
	"none":        {},
	"local":       {},
	"distributed": {},
}

// validDefaultStateStorages are the accepted database_defaults.raft.state_storage values.
var validDefaultStateStorages = map[string]struct{}{
	"pebble": {},
	"file":   {},
	"memory": {},
}

// Validate refuses an unknown backend, cluster mode or state storage and a
// negative replica count. Empty fields are valid: they leave the choice to
// the run mode's default.
func (d DatabaseDefaults) Validate() error {
	var errs errorList
	if d.Backend != "" {
		if _, ok := validDatabaseBackends[d.Backend]; !ok {
			errs.add(&DatabaseDefaultsError{Field: "database_defaults.backend", Value: d.Backend,
				Message: "must be one of: memory, file, pebble, raft, objstore"})
		}
	}
	if d.Replicas < 0 {
		errs.add(&DatabaseDefaultsError{Field: "database_defaults.replicas", Value: fmt.Sprint(d.Replicas),
			Message: "must be zero or more"})
	}
	if d.Raft.ClusterMode != "" {
		if _, ok := validDefaultClusterModes[d.Raft.ClusterMode]; !ok {
			errs.add(&DatabaseDefaultsError{Field: "database_defaults.raft.cluster_mode", Value: d.Raft.ClusterMode,
				Message: "must be one of: none, local, distributed"})
		}
	}
	if d.Raft.StateStorage != "" {
		if _, ok := validDefaultStateStorages[d.Raft.StateStorage]; !ok {
			errs.add(&DatabaseDefaultsError{Field: "database_defaults.raft.state_storage", Value: d.Raft.StateStorage,
				Message: "must be one of: pebble, file, memory"})
		}
	}
	return errs.err()
}
