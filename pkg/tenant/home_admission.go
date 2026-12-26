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

package tenant

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// HomeAdmission admits operations on the home stores LocalHomes returns. A
// standalone home store is the tenant's own local engine, with no Raft group
// to stop, so the composer that re-encrypts a tenant's barrier fences
// and drains the tenant's home-store operations through this seam for the
// whole migration.
type HomeAdmission interface {
	// AdmitHome admits one operation on tenantID's home store. It returns
	// the release the operation calls exactly once when it is done, or the
	// error refusing the operation, which the operation returns unchanged.
	AdmitHome(tenantID string) (release func(), err error)
}

// ContextHomeAdmission is a HomeAdmission that also reads the operation's
// context: the composer re-encrypting a tenant's barrier marks its own
// context so the reads it makes under its fence (listing the tenant's
// databases after the fence is set) are admitted, while every other
// operation is refused as AdmitHome refuses it. A home store whose
// admission implements it admits each operation through AdmitHomeContext.
type ContextHomeAdmission interface {
	HomeAdmission
	// AdmitHomeContext admits one operation on tenantID's home store made
	// under ctx, like AdmitHome.
	AdmitHomeContext(ctx context.Context, tenantID string) (release func(), err error)
}

// admitHome admits one operation of tenantID made under ctx through
// admission, by its context when it reads one.
func admitHome(ctx context.Context, admission HomeAdmission, tenantID string) (func(), error) {
	if ca, ok := admission.(ContextHomeAdmission); ok {
		return ca.AdmitHomeContext(ctx, tenantID)
	}
	return admission.AdmitHome(tenantID)
}

// LocalHomesOption configures LocalHomes.
type LocalHomesOption func(*LocalHomes)

// WithHomeAdmission makes every operation on a home store LocalHomes builds
// pass admission first. Without it every operation is admitted.
func WithHomeAdmission(admission HomeAdmission) LocalHomesOption {
	return func(h *LocalHomes) { h.admission = admission }
}

// HomeIndexCheck reports, without creating or writing anything, whether a
// home the HomeOpener opens can serve every index definition of
// entityType. It answers with the typed error the home's own
// RegisterEntityIndexes gives an unsupported definition
// (kvstore.ErrIndexUnsupported), and nil when the home would take them.
type HomeIndexCheck func(entityType string, indexes []kvstore.EntityIndex) error

// WithHomeIndexCheck gives LocalHomes the capability check of the homes its
// opener opens. Under an admission, RegisterEntityIndexes defers the
// home's write of a declaration to the next admitted operation, so it
// answers the capability at the call through check: a caller learns that
// an index is unsupported where kvstore.KVStore says it does, at
// registration, and an unsupported declaration is never recorded. Without
// it, an unsupported declaration is reported by the admitted operation that
// applies it.
func WithHomeIndexCheck(check HomeIndexCheck) LocalHomesOption {
	return func(h *LocalHomes) { h.indexCheck = check }
}

// admittedHomeStore is the home store LocalHomes returns. Each data
// operation holds admission, when LocalHomes has one, for its whole duration,
// a Scan's callbacks included, and runs against the home opened over the
// barrier the registry holds for the tenant when it is admitted: a store
// obtained before a migration and used after it writes under the keyed
// barrier the migration installed, never the one it replaced.
type admittedHomeStore struct {
	homes    *LocalHomes
	tenantID string
	// incarnation is the barrier the store was handed out over: every
	// operation requires the tenant's current barrier to serve the same
	// incarnation (homecoord.SameIncarnation), so a store kept
	// past the tenant's removal never reaches a tenant later registered
	// under its ID. Nil binds none.
	incarnation *seal.TenantBarrier

	// indexes are the index declarations made on this store; see
	// homeIndexDecls.
	indexes homeIndexDecls
}

// Compile-time interface check.
var _ HomeKVStore = (*admittedHomeStore)(nil)

// admitted runs op, made under ctx, under one admission of s's tenant (none
// when LocalHomes has no admission), against the tenant's current home.
func admitted[T any](ctx context.Context, s *admittedHomeStore, op func(HomeKVStore) (T, error)) (T, error) {
	var zero T
	if s.homes.admission != nil {
		release, err := admitHome(ctx, s.homes.admission, s.tenantID)
		if err != nil {
			return zero, err
		}
		defer release()
	}
	home, gen, release, err := s.homes.home(ctx, s.tenantID, s.incarnation)
	if err != nil {
		return zero, err
	}
	defer release()
	if s.homes.admission != nil {
		if err := s.indexes.apply(ctx, home, gen); err != nil {
			return zero, err
		}
	}
	return op(home)
}

// homeIndexDecl is one RegisterEntityIndexes call on an admitted home store.
type homeIndexDecl struct {
	entityType string
	indexes    []kvstore.EntityIndex
}

// homeIndexDecls holds the index declarations made on one admitted home
// store. RegisterEntityIndexes takes no admission, so it only records
// the declaration here; every admitted operation applies the declarations
// its home has not yet taken, under that operation's admission, before the
// operation itself. A fenced home is thus never written by a registration,
// and a home opened anew (over a barrier a migration installed) takes every
// declaration again before its first operation.
type homeIndexDecls struct {
	mu    sync.Mutex
	decls []homeIndexDecl
	// gen names the home the first applied declarations went to; a new
	// home starts again from the first declaration. It is the home's
	// generation when its opener reports one (homegen.Opener). The
	// declarations never retain a home's engine, which a seal closes and
	// whose memory records must not stay reachable from here: a home whose
	// opener reports no generation (0) takes every declaration again before
	// each operation (registration is idempotent).
	gen     uint64
	applied int
	// refused are the refusals no operation has reported yet.
	refused []homeIndexRefusal
}

// homeIndexRefusal is the refusal of the declaration of the index named name.
type homeIndexRefusal struct {
	name string
	err  *HomeIndexRefusedError
}

// ownIndexRefusalsKey is the context key of the index names whose refusals an
// operation reports.
type ownIndexRefusalsKey struct{}

// withOwnIndexRefusals returns a context whose operations on an admitted home
// store report only the refusals of the indexes named names, and leave every
// other one for the next operation that names none, its declarer's.
func withOwnIndexRefusals(ctx context.Context, names ...string) context.Context {
	return context.WithValue(ctx, ownIndexRefusalsKey{}, names)
}

// takeRefused removes and returns the refusals an operation made under ctx
// reports: all of them, or those withOwnIndexRefusals left to it.
func (d *homeIndexDecls) takeRefused(ctx context.Context) []error {
	own, marked := ctx.Value(ownIndexRefusalsKey{}).([]string)
	var taken []error
	d.refused = slices.DeleteFunc(d.refused, func(r homeIndexRefusal) bool {
		if marked && !slices.Contains(own, r.name) {
			return false
		}
		taken = append(taken, r.err)
		return true
	})
	return taken
}

// declare records one registration.
func (d *homeIndexDecls) declare(entityType string, indexes []kvstore.EntityIndex) {
	d.mu.Lock()
	defer d.mu.Unlock()
	// One declaration per definition: each reaches the home, and succeeds,
	// is refused or is retried, on its own, so a refusal of one definition
	// never drops another of the same call.
	for _, ei := range indexes {
		d.decls = append(d.decls, homeIndexDecl{entityType: entityType, indexes: []kvstore.EntityIndex{ei}})
	}
}

// apply registers on home, of generation gen (0 when unknown), in order,
// the declarations it has not taken. A declaration the home refuses
// permanently (permanentIndexRefusal) is dropped and reported once, to the
// operation that applied it (HomeIndexRefusedError), or to a later one when
// that operation reports only its own (withOwnIndexRefusals), since
// registering it again cannot succeed: an unsupported definition, the index cap, or a
// unique index over existing duplicates. The operations after it go on,
// so one refused declaration does not hold up the tenant's unrelated
// operations, including the delete that would clear a duplicate. Any other
// failure -- the home's availability, a storage read or commit -- fails
// the operation and keeps the declaration, and those after it, for the
// next operation: a constraint is never dropped on a transient error.
func (d *homeIndexDecls) apply(ctx context.Context, home HomeKVStore, gen uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.decls) == 0 {
		d.gen, d.applied = 0, 0
		return errors.Join(d.takeRefused(ctx)...)
	}
	if gen == 0 || gen != d.gen {
		d.gen, d.applied = gen, 0
	}
	for d.applied < len(d.decls) {
		decl := d.decls[d.applied]
		if err := home.RegisterEntityIndexes(decl.entityType, decl.indexes); err != nil {
			if !permanentIndexRefusal(err) {
				return errors.Join(append(d.takeRefused(ctx), err)...)
			}
			d.decls = slices.Delete(d.decls, d.applied, d.applied+1)
			d.refused = append(d.refused, homeIndexRefusal{
				name: decl.indexes[0].ResolvedName(decl.entityType),
				err:  &HomeIndexRefusedError{EntityType: decl.entityType, Err: err},
			})
			continue
		}
		d.applied++
	}
	if len(d.decls) == 0 {
		d.gen, d.applied = 0, 0
	}
	return errors.Join(d.takeRefused(ctx)...)
}

// permanentIndexRefusal reports whether err is a refusal of an index
// definition that registering it again cannot overcome: a definition the
// store cannot maintain (kvstore.ErrIndexUnsupported), a unique index over
// duplicate values, or a refusal the store marks permanent by wrapping it
// in *HomeIndexRefusedError (the index cap among them). Every other error
// is treated as transient.
func permanentIndexRefusal(err error) bool {
	var refused *HomeIndexRefusedError
	var unique *index.UniqueViolationError
	return errors.Is(err, kvstore.ErrIndexUnsupported) || errors.As(err, &refused) || errors.As(err, &unique)
}

// homeUnavailable reports whether err is a failure of the home's
// availability rather than a refusal of the declaration: a sealed or
// closing home, a stale store, or the caller's context.
// HomeIndexRefusedError reports an index declaration on an admitted home
// store that the home refused permanently when the declaration reached it.
// The declaration is dropped: it is reported once, to the operation that
// applied it, or to a later one when that was an OpenDAO of another caller's.
// A home's store wraps a refusal in it to mark the refusal
// permanent (an index cap reached).
type HomeIndexRefusedError struct {
	EntityType string
	Err        error
}

func (e *HomeIndexRefusedError) Error() string {
	return "tenant: home refused the indexes declared for " + e.EntityType + ": " + e.Err.Error()
}

func (e *HomeIndexRefusedError) Unwrap() error { return e.Err }

// admittedErr runs op, which returns only an error, under one admission.
func admittedErr(ctx context.Context, s *admittedHomeStore, op func(HomeKVStore) error) error {
	_, err := admitted(ctx, s, func(inner HomeKVStore) (struct{}, error) { return struct{}{}, op(inner) })
	return err
}

// Put implements kvstore.KVStore.
func (s *admittedHomeStore) Put(ctx context.Context, key string, value []byte) error {
	return admittedErr(ctx, s, func(inner HomeKVStore) error { return inner.Put(ctx, key, value) })
}

// Get implements kvstore.KVStore.
func (s *admittedHomeStore) Get(ctx context.Context, key string) ([]byte, error) {
	return admitted(ctx, s, func(inner HomeKVStore) ([]byte, error) { return inner.Get(ctx, key) })
}

// Delete implements kvstore.KVStore.
func (s *admittedHomeStore) Delete(ctx context.Context, key string) error {
	return admittedErr(ctx, s, func(inner HomeKVStore) error { return inner.Delete(ctx, key) })
}

// Scan implements kvstore.KVStore.
func (s *admittedHomeStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	return admittedErr(ctx, s, func(inner HomeKVStore) error { return inner.Scan(ctx, prefix, fn) })
}

// List implements kvstore.KVStore.
func (s *admittedHomeStore) List(ctx context.Context, prefix string) ([]string, error) {
	return admitted(ctx, s, func(inner HomeKVStore) ([]string, error) { return inner.List(ctx, prefix) })
}

// Exists implements kvstore.KVStore.
func (s *admittedHomeStore) Exists(ctx context.Context, key string) (bool, error) {
	return admitted(ctx, s, func(inner HomeKVStore) (bool, error) { return inner.Exists(ctx, key) })
}

// RegisterEntityIndexes implements kvstore.KVStore. It reads and writes no
// record, so it needs no admission. Under an admission it declares the
// indexes in memory only (homeIndexDecls): the home keeps its index list in
// its own store, so the declaration reaches the home inside the next
// admitted operation, and a fenced home is left unchanged. It still answers
// the capability at the call (WithHomeIndexCheck): an unsupported
// definition is refused with the home's own typed error and is not
// recorded. It also fails when the tenant's barrier is no longer
// registered. Without an
// admission there is no fence, and the home takes the declaration at once.
func (s *admittedHomeStore) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	if s.homes.admission != nil {
		// The tenant's barrier is resolved, which reads nothing from the
		// home: a tenant whose barrier left the registry has no home to
		// declare indexes on.
		tb, err := s.homes.registry.GetTenant(s.tenantID)
		if err != nil {
			return err
		}
		if s.incarnation != nil && !homecoord.SameIncarnation(s.incarnation, tb) {
			return homecoord.ErrHomeStoreStale
		}
		// The capability is answered here, at the call, as the home's own
		// registration answers it; only the write is deferred.
		if check := s.homes.indexCheck; check != nil {
			if err := check(entityType, indexes); err != nil {
				return err
			}
		}
		s.indexes.declare(entityType, indexes)
		return nil
	}
	home, _, release, err := s.homes.home(context.Background(), s.tenantID, s.incarnation)
	if err != nil {
		return err
	}
	defer release()
	return home.RegisterEntityIndexes(entityType, indexes)
}

// QueryIndex implements kvstore.KVStore.
func (s *admittedHomeStore) QueryIndex(ctx context.Context, indexName string, value []byte) ([][]byte, error) {
	return admitted(ctx, s, func(inner HomeKVStore) ([][]byte, error) { return inner.QueryIndex(ctx, indexName, value) })
}

// ScanIndex implements kvstore.KVStore.
func (s *admittedHomeStore) ScanIndex(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error) {
	return admitted(ctx, s, func(inner HomeKVStore) (map[string][][]byte, error) {
		return inner.ScanIndex(ctx, indexName, start, end)
	})
}

// QueryCompoundIndex implements kvstore.KVStore.
func (s *admittedHomeStore) QueryCompoundIndex(ctx context.Context, indexName string, values [][]byte) ([][]byte, error) {
	return admitted(ctx, s, func(inner HomeKVStore) ([][]byte, error) {
		return inner.QueryCompoundIndex(ctx, indexName, values)
	})
}

// ScanCompoundIndex implements kvstore.KVStore.
func (s *admittedHomeStore) ScanCompoundIndex(ctx context.Context, indexName string, prefixValues [][]byte, rangeStart, rangeEnd []byte) (map[string][][]byte, error) {
	return admitted(ctx, s, func(inner HomeKVStore) (map[string][][]byte, error) {
		return inner.ScanCompoundIndex(ctx, indexName, prefixValues, rangeStart, rangeEnd)
	})
}

// PutIfAbsent implements kvstore.AtomicKVStore.
func (s *admittedHomeStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return admitted(ctx, s, func(inner HomeKVStore) (bool, error) { return inner.PutIfAbsent(ctx, key, value) })
}

// CompareAndDelete implements kvstore.AtomicKVStore.
func (s *admittedHomeStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return admitted(ctx, s, func(inner HomeKVStore) (bool, error) { return inner.CompareAndDelete(ctx, key, expected) })
}

// CompareAndSwap implements kvstore.AtomicKVStore.
func (s *admittedHomeStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return admitted(ctx, s, func(inner HomeKVStore) (bool, error) {
		return inner.CompareAndSwap(ctx, key, expected, next)
	})
}

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore.
func (s *admittedHomeStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return admitted(ctx, s, func(inner HomeKVStore) (bool, error) {
		return inner.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
	})
}

// PutAllIfAllUnchanged implements kvstore.MultiGuardedBatchKVStore.
func (s *admittedHomeStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return admitted(ctx, s, func(inner HomeKVStore) (bool, error) {
		return inner.PutAllIfAllUnchanged(ctx, guards, writes)
	})
}

// HasGuardedBatch reports what the tenant's open home store reports (kvstore.GuardedBatchReporter); false when the tenant's
// entry cannot be resolved.
func (s *admittedHomeStore) HasGuardedBatch() bool {
	home, _, release, err := s.homes.home(context.Background(), s.tenantID, s.incarnation)
	if err != nil {
		return false
	}
	defer release()
	return kvstore.HasGuardedBatch(home)
}
