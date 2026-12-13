// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// databaseProvisioner is the slice of *database.Manager boot provisioning
// uses. The databases it provisions are the system tenant's, so every
// lookup resolves the (system tenant, name) pair: a tenant's database of the
// same name is neither reached nor makes the name ambiguous.
type databaseProvisioner interface {
	GetOwned(name, tenantID string) (*database.Database, error)
	Provision(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error)
	UpdateProtocolForTenant(ctx context.Context, name string, protocol database.ProtocolConfig) error
	UpdateSQLForTenant(ctx context.Context, name string, sqlCfg *database.SQLConfig) error
}

var _ databaseProvisioner = (*database.Manager)(nil)

// provisionDatabases creates or opens every database the configuration
// lists, then the --sql-database one when a SQL wire protocol is enabled.
//
// It must run after lifecycle.BuildServices has attached the keyspace
// reclaimer to the manager: a name an earlier boot dropped still carries a
// tombstone in the store, and only the reclaimer can clear it. Without one,
// database.Manager refuses the name with *database.ReclaimerRequiredError
// rather than create a database whose every write the tombstone would
// refuse. Provision is idempotent, so a re-run finds every database present.
//
// Provisioning a name marks it live in the system shard's drop-fence
// marker, a Raft write, so it first waits for that shard to know its
// leader: a proposal made before any leader is elected is refused rather
// than queued, and a follower's proposal is forwarded only once it knows
// where to. The wait runs in rounds of leaderWaitBudget(f) and ends only
// with ctx.
//
// server.AwaitShardLeader only confirms a leader is locally KNOWN, not that the shard
// has finished settling onto it (the same ReadIndex warm-up / election
// churn server.WhileSystemShardSettling exists for elsewhere in this
// daemon's boot): the drop-fence write itself can still race that window
// and come back *service.NotLeaderError with no leader named, immediately
// after server.AwaitShardLeader returned successfully. Every write below is retried
// through WhileSystemShardSettling for exactly that reason; any other
// error class is returned at once.
func provisionDatabases(ctx context.Context, f *startFlags, dbs databaseProvisioner, node server.LeaderSource) error {
	if err := server.AwaitShardLeader(ctx, node, leaderWaitBudget(f), shard.ShardKV); err != nil {
		return &DatabaseProvisionError{Step: "wait for leader", Err: err}
	}
	ctx = tenant.WithTenantID(ctx, tenantid.System)
	// Every step below is a write and runs on the boot's context, not the
	// attempt's: a cut-off attempt would leave a proposal in flight whose
	// retry races it.
	for _, cfg := range configuredDatabases(f) {
		held := false
		if err := whileShardIDsActivate(ctx, leaderWaitBudget(f), shardIDsActivationPoll, func() error {
			return server.WhileSystemShardSettling(ctx, node, "provision database "+cfg.Name, func(context.Context) error {
				_, err := dbs.Provision(ctx, cfg)
				if heldElsewhere(err) {
					held = true
					return nil
				}
				return err
			})
		}); err != nil {
			return err
		}
		// In raft mode the node that first provisioned the database holds
		// it; this node forwards to it and applies none of its settings.
		if held {
			slog.Info("configured database is held by another node; not opening it here", "database", cfg.Name)
			continue
		}
		// The file declares the database's SQL settings: a database that
		// already existed (Provision is idempotent) takes them too, the
		// same way the SQL-database special case below reapplies its
		// protocol config on every boot.
		if cfg.SQL != nil {
			if err := server.WhileSystemShardSettling(ctx, node, "update SQL settings of database "+cfg.Name, func(context.Context) error {
				return dbs.UpdateSQLForTenant(ctx, cfg.Name, cfg.SQL)
			}); err != nil {
				return err
			}
		}
	}
	if f.sqlDatabase == "" || (!f.enableMySQL && !f.enablePgSQL) {
		return nil
	}
	_, err := dbs.GetOwned(f.sqlDatabase, tenantid.System)
	if heldElsewhere(err) {
		return nil
	}
	if err == nil {
		return server.WhileSystemShardSettling(ctx, node, "update protocol of SQL database "+f.sqlDatabase, func(context.Context) error {
			return dbs.UpdateProtocolForTenant(ctx, f.sqlDatabase, sqlDatabaseConfig(f).Protocol)
		})
	}
	var nfe *database.NotFoundError
	var dde *database.DroppingError
	switch {
	case errors.As(err, &nfe):
		// The SQL database is a Raft database on a Raft node: its create
		// claims a cluster-wide shard ID, so it waits for cluster-shard-ids
		// the same way a configured database does.
		return whileShardIDsActivate(ctx, leaderWaitBudget(f), shardIDsActivationPoll, func() error {
			return server.WhileSystemShardSettling(ctx, node, "provision SQL database "+f.sqlDatabase, func(context.Context) error {
				_, err := dbs.Provision(ctx, sqlDatabaseConfig(f))
				if heldElsewhere(err) {
					return nil
				}
				return err
			})
		})
	case errors.As(err, &dde):
		// The SQL database is fenced by a drop still in flight, most likely
		// one a crash interrupted. Failing boot would leave the node
		// unrecoverable without manual intervention; finishing the drop is a
		// destructive decision boot has no basis to make. The node comes up
		// without --sql-database until the drop is completed or retried
		// through the API.
		slog.Warn("configured SQL database is being dropped; startup is not auto-provisioning it this boot",
			"database", f.sqlDatabase)
		return nil
	default:
		return err
	}
}

// shardIDsActivationPoll is how often whileShardIDsActivate retries.
const shardIDsActivationPoll = 250 * time.Millisecond

// whileShardIDsActivate runs provision until it returns anything but the
// cluster-shard-ids NotActiveError. A provisioned raft database claims its
// group's shard ID, and the claim is refused until the feature gate (started
// before provisioning) has activated cluster-shard-ids, which on a fresh
// cluster waits for every member's advertisement. The wait is bounded by
// budget: past it boot fails with a *DatabaseProvisionError naming the step,
// never waits forever.
func whileShardIDsActivate(ctx context.Context, budget, poll time.Duration, provision func() error) error {
	deadline := time.Now().Add(budget)
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for {
		err := provision()
		var notActive *feature.NotActiveError
		if !errors.As(err, &notActive) || notActive.Feature != featuregate.ClusterShardIDs {
			return err
		}
		if !time.Now().Before(deadline) {
			return &DatabaseProvisionError{Step: "wait for cluster-shard-ids to activate", Err: err}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// heldElsewhere reports whether err is the refusal of a database another
// node holds (*placement.NotAReplicaError): in raft mode a provisioned local
// database is held by the one node that recorded it, and the others forward.
func heldElsewhere(err error) bool {
	var nar *placement.NotAReplicaError
	return errors.As(err, &nar)
}

// configuredDatabases returns the database configurations the daemon's
// configuration lists. MySQL, PostgreSQL and Etcd carry through to each
// database's Protocol -- previously only the SQL settings did, so a
// `databases:` entry's own `mysql`/`postgresql`/`etcd` block was silently
// dropped at provisioning time regardless of build tags, the same class of
// defect the etcd-specific case of it was named for (go-qrdb review).
func configuredDatabases(f *startFlags) []database.DatabaseConfig {
	cfgs := make([]database.DatabaseConfig, 0, len(f.databases))
	for _, dbCfg := range f.databases {
		cfg := database.DatabaseConfig{
			Name:    dbCfg.Name,
			Backend: database.BackendType(dbCfg.Backend),
			Protocol: database.ProtocolConfig{
				MySQL:      dbCfg.MySQL,
				PostgreSQL: dbCfg.PostgreSQL,
			},
			SQL:      databaseSQLConfig(dbCfg.SQL),
			Objstore: databaseObjstoreConfig(dbCfg.Objstore),
		}
		if dbCfg.Etcd != nil {
			cfg.Protocol.Etcd = &database.EtcdConfig{
				Enabled:             dbCfg.Etcd.Enabled,
				ListenAddr:          dbCfg.Etcd.ListenAddr,
				AdvertiseClientURLs: dbCfg.Etcd.AdvertiseClientURLs,
			}
		}
		cfgs = append(cfgs, cfg)
	}
	return cfgs
}

// databaseObjstoreConfig carries a configured database's objstore block to
// the database record: the provider, its non-secret settings and the files
// naming its credential, never a credential value. A nil block stays nil.
func databaseObjstoreConfig(c *qrdbconfig.ObjstoreConfig) *database.DatabaseObjstoreConfig {
	if c == nil {
		return nil
	}
	return &database.DatabaseObjstoreConfig{
		Provider:   c.Provider,
		Settings:   maps.Clone(c.Settings),
		KeyFile:    c.Credentials.KeyFile,
		SecretFile: c.Credentials.SecretFile,
	}
}

// rejectInlineObjstoreCredentials refuses, at config load, a credential
// written into the settings of the node's storage.objstore block or of any
// database's objstore block: a credential is referenced by file under the
// block's credentials. pkg/config does not import go-objstore, so its owner
// of the credential setting names is consulted here. The error names the
// field, never the value.
func rejectInlineObjstoreCredentials(cfg *qrdbconfig.Config) error {
	reject := func(field string, settings map[string]string) error {
		if err := objstore.RejectCredentialSettings(settings); err != nil {
			return &qrdbconfig.ValidationError{
				Field:  field + ".settings",
				Reason: "carries a credential inline; reference it by file under " + field + ".credentials",
				Err:    err,
			}
		}
		return nil
	}
	if err := reject("storage.objstore", cfg.Storage.Objstore.Settings); err != nil {
		return err
	}
	for i, db := range cfg.Databases {
		if db.Objstore == nil {
			continue
		}
		if err := reject("databases["+strconv.Itoa(i)+"].objstore", db.Objstore.Settings); err != nil {
			return err
		}
	}
	return nil
}

// sqlDatabaseConfig returns the configuration --sql-database is provisioned
// with: a database on the node's database_defaults backend (else the run
// mode's default), serving the enabled SQL wire protocols. It names no
// backend, so --sm never picks one: Manager.Provision fills the defaults
// once and records them.
func sqlDatabaseConfig(f *startFlags) database.DatabaseConfig {
	return database.DatabaseConfig{
		Name: f.sqlDatabase,
		Protocol: database.ProtocolConfig{
			MySQL:      f.enableMySQL,
			PostgreSQL: f.enablePgSQL,
		},
	}
}

// validateConfiguredDatabases rejects an invalid configured database before
// the node starts. Provisioning itself waits for the data plane, and a
// configuration error must not wait for a Raft leader to be reported.
//
// RefuseEtcdNotCompiled runs over EVERY configured entry here, before
// provisionDatabases provisions any of them: on a binary without
// qrdb_etcd, a `databases:` list with its etcd-enabled entry listed
// second must refuse before the first entry is ever created, not after --
// this is the one caller the capability check added for pkg/service's own
// Create/CreateForTenant/UpdateEtcd/UpdateEtcdForTenant could not reach
// (boot-time provisioning calls *database.Manager directly), so it carries
// the same all-before-any discipline cfg.Validate() already has here
// rather than being interleaved into provisionDatabases' per-entry loop.
func validateConfiguredDatabases(f *startFlags) error {
	for _, cfg := range configuredDatabases(f) {
		if err := cfg.Validate(); err != nil {
			return err
		}
		if err := service.RefuseEtcdNotCompiled(cfg.Protocol.Etcd); err != nil {
			return err
		}
	}
	return nil
}
