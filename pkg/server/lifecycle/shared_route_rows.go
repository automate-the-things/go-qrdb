// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"context"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// SharedRouteRowsError reports that a named database would be opened over a
// binding of its own while the node's shared store still holds rows under
// the prefix it was served from before (Prefix). Its own store would serve
// an empty view of them, so the open is refused instead. Nothing copies or
// relocates the rows (docs/databases/architecture.md, OD-10).
type SharedRouteRowsError struct {
	TenantID string
	Database string
	Prefix   string
}

func (e *SharedRouteRowsError) Error() string {
	return "lifecycle: database " + e.TenantID + "/" + e.Database +
		" has rows under its old shared prefix " + strconv.Quote(e.Prefix) +
		"; it is not opened over its own binding, which would not serve them"
}

// SharedRouteProbeError reports that the shared store could not be read to
// learn whether a database still has rows on its old shared route. The open
// fails closed.
type SharedRouteProbeError struct {
	TenantID string
	Database string
	Prefix   string
	Err      error
}

func (e *SharedRouteProbeError) Error() string {
	return "lifecycle: probe old shared prefix " + strconv.Quote(e.Prefix) + " of database " +
		e.TenantID + "/" + e.Database + ": " + errText(e.Err)
}

func (e *SharedRouteProbeError) Unwrap() error { return e.Err }

var _ database.SharedRouteProbeWiring = (*LocalBindingFactory)(nil)

// SetSharedRouteProbe makes Create refuse a database whose binding it
// materializes while probe finds rows under the database's old shared
// prefixes (database.SharedRouteProbeWiring). A nil probe probes nothing.
func (f *LocalBindingFactory) SetSharedRouteProbe(probe database.SharedRouteProbe) {
	if probe == nil {
		f.sharedRows.Store(nil)
		return
	}
	f.sharedRows.Store(&probe)
}

// refuseSharedRouteRows returns a *SharedRouteRowsError when the shared
// store holds a row under any prefix cfg's database was keyed by on the
// shared route (service.NamespacedKeyPrefixes of its namespace).
func (f *LocalBindingFactory) refuseSharedRouteRows(cfg database.DatabaseConfig) error {
	p := f.sharedRows.Load()
	if p == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), tenantHomeLookupTimeout)
	defer cancel()
	for _, prefix := range service.NamespacedKeyPrefixes(tenant.ComposeNamespace(cfg.TenantID, cfg.Name)) {
		found, err := (*p)(ctx, prefix)
		if err != nil {
			return &SharedRouteProbeError{TenantID: cfg.TenantID, Database: cfg.Name, Prefix: prefix, Err: err}
		}
		if found {
			return &SharedRouteRowsError{TenantID: cfg.TenantID, Database: cfg.Name, Prefix: prefix}
		}
	}
	return nil
}

// KVSharedRouteProbe probes kv, the node's shared system store, listing
// every key under a prefix -- the internal namespace included, as the
// shared route stored it (service.KVServicer.ListAll). A nil kv probes
// nothing.
func KVSharedRouteProbe(kv service.KVServicer) database.SharedRouteProbe {
	if kv == nil {
		return nil
	}
	return func(ctx context.Context, prefix string) (bool, error) {
		keys, err := kv.ListAll(ctx, prefix)
		if err != nil {
			return false, err
		}
		return len(keys) > 0, nil
	}
}
