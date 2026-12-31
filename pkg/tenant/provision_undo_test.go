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

package tenant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// lastingStampKey and homeStampKey are the stamps of "acme" in the outside
	// store: the one that outlives the tenant and the one of its home.
	lastingStampKey = "stamp/lasting/acme"
	homeStampKey    = "stamp/home/acme"

	// credentialKey and keyspaceKey are what "acme" has in the outside store
	// besides its identities.
	credentialKey = "credential/acme"
	keyspaceKey   = "keyspace/acme"
)

// errCompareRefused is a replicated store's answer to a write whose compare
// does not hold.
var errCompareRefused = errors.New("test: compare refused")

// undoCompare is the context key of the compare a replicated store applies
// with every write.
type undoCompare struct{}

// outsideStore stands for the stores a cleanup writes besides the tenant
// metadata store. A replicated one applies the compare its context carries, a
// local one knows only the guards of a batch. Once a claim is stamped, a
// write that compares it neither way fails the test.
type outsideStore struct {
	*kvstoretest.GuardedMemoryStore
	t          *testing.T
	replicated bool
	stamped    bool
	event      func(string)
}

func (s *outsideStore) write(ctx context.Context, key string, guards []kvstore.Guard, apply func() (bool, error)) (bool, error) {
	compare, proposed := ctx.Value(undoCompare{}).(kvstore.Guard)
	proposed = proposed && s.replicated
	if s.stamped && !proposed && !slices.ContainsFunc(guards, func(g kvstore.Guard) bool { return g.Key == lastingStampKey }) {
		s.t.Errorf("%s was written without a compare of the claim", key)
	}
	s.event("before write " + key)
	if proposed {
		stamp, err := s.Get(ctx, compare.Key)
		if err != nil {
			return false, err
		}
		if !bytes.Equal(stamp, compare.Value) {
			return false, errCompareRefused
		}
	}
	applied, err := apply()
	if applied && err == nil {
		s.event("after write " + key)
	}
	return applied, err
}

func (s *outsideStore) Put(ctx context.Context, key string, value []byte) error {
	_, err := s.write(ctx, key, nil, func() (bool, error) { return true, s.GuardedMemoryStore.Put(ctx, key, value) })
	return err
}

func (s *outsideStore) Delete(ctx context.Context, key string) error {
	_, err := s.write(ctx, key, nil, func() (bool, error) { return true, s.GuardedMemoryStore.Delete(ctx, key) })
	return err
}

func (s *outsideStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return s.write(ctx, key, nil, func() (bool, error) { return s.GuardedMemoryStore.CompareAndDelete(ctx, key, expected) })
}

func (s *outsideStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.write(ctx, writes[0].Key, guards, func() (bool, error) {
		return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	})
}

// remove removes key as an undo's step does: in a proposal that carries ctx's
// compare, or in a batch guarded with it.
func (s *outsideStore) remove(ctx context.Context, key string) error {
	if s.replicated {
		return s.Delete(ctx, key)
	}
	compare, ok := ctx.Value(undoCompare{}).(kvstore.Guard)
	if !ok {
		return errCompareRefused
	}
	applied, err := s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{compare}, []kvstore.KV{{Key: key, Delete: true}})
	if err == nil && !applied {
		err = errCompareRefused
	}
	return err
}

// undoEnv is a tenant service with everything an undo removes besides the
// tenant's records.
type undoEnv struct {
	*fenceHarness
	out       *outsideStore
	databases *listingLister

	// log is every event of an undo in its order; on, when set, runs at each.
	log []string
	on  func(event string)

	// fail answers the seam named by its key.
	fail map[string]error
}

func (e *undoEnv) event(name string) {
	e.log = append(e.log, name)
	if e.on != nil {
		e.on(name)
	}
}

// RevokeTenantCredentials implements CredentialRevoker.
func (e *undoEnv) RevokeTenantCredentials(ctx context.Context, _ string) error {
	return errors.Join(e.fail["revoke"], e.out.remove(ctx, credentialKey))
}

// ReclaimTenantKeyspace implements KeyspaceReclaimer.
func (e *undoEnv) ReclaimTenantKeyspace(ctx context.Context, _ string) error {
	return errors.Join(e.fail["reclaim"], e.out.remove(ctx, keyspaceKey))
}

// RetireTenantHome implements HomeRetirer.
func (e *undoEnv) RetireTenantHome(context.Context, string) error {
	e.event("home retired")
	return e.fail["retire-home"]
}

// CloseTenantRuntime implements TenantRuntimeCloser.
func (e *undoEnv) CloseTenantRuntime(context.Context, string) error {
	e.event("runtime closed")
	return e.fail["close-runtime"]
}

// newOutsideStore returns an empty outside store.
func newOutsideStore(t *testing.T, replicated bool) *outsideStore {
	return &outsideStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), t: t, replicated: replicated, event: func(string) {}}
}

// newUndoEnv wires h's service to out. Its identities are released from the
// store the resolver hands out on a replicated engine, and from the index's
// own store on a local one, as the two are composed.
func newUndoEnv(t *testing.T, h *fenceHarness, out *outsideStore) *undoEnv {
	t.Helper()
	e := &undoEnv{fenceHarness: h, out: out, databases: &listingLister{}, fail: map[string]error{}}
	out.event = e.event
	wiring := h.svc.(TeardownWiring)
	wiring.SetDatabaseLister(e.databases)
	wiring.SetKeyspaceReclaimer(e)
	h.svc.(CredentialTeardownWiring).SetCredentialRevoker(e)
	if svc, ok := h.svc.(*TenantService); ok {
		svc.SetHomeRetirer(e)
		svc.SetTenantRuntimeCloser(e)
	}
	index, err := NewIdentityIndex(out, h.svc)
	require.NoError(t, err)
	if out.replicated {
		resolver, rerr := NewStoreResolver(out, nil, h.svc)
		require.NoError(t, rerr)
		index, err = NewResolvedIdentityIndex(resolver)
		require.NoError(t, err)
	}
	h.svc.(IdentityTeardownWiring).SetIdentityReleaser(index.(IdentityReleaser))
	if h.hooks != nil {
		h.hooks.before = func(writes []kvstore.KV) error {
			if step := metadataStep(writes); step != "" {
				e.event("before " + step)
				return e.fail[step]
			}
			return nil
		}
		h.hooks.after = func(writes []kvstore.KV) error {
			if step := metadataStep(writes); step != "" {
				e.event("after " + step)
			}
			return nil
		}
	}
	return e
}

// metadataStep names the step of an undo that commits writes to the metadata
// store, "" when it is none.
func metadataStep(writes []kvstore.KV) string {
	switch {
	case !writesKey(writes, tombstoneKey("acme")):
		return ""
	case writesKey(writes, MetadataKey("acme")):
		return "retire"
	case writesKey(writes, provisionFenceKey("acme")):
		return "relinquish"
	}
	return ""
}

// abandon leaves "acme" as an import that died while it filled the tenant:
// fenced, provisioning, and with a credential, a key and a claimed user in
// the outside store.
func (e *undoEnv) abandon(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	crashBeforeBind(t, e.svc, "acme", e.isolation, WithProvisionFence())
	require.NoError(t, e.out.Put(ctx, credentialKey, []byte("secret")))
	require.NoError(t, e.out.Put(ctx, keyspaceKey, []byte("value")))
	var claims kvstore.KVStore = e.out
	if e.out.replicated {
		resolver, err := NewStoreResolver(e.out, nil, e.svc)
		require.NoError(t, err)
		claims, err = resolver.Resolve(ctx, tenantid.System)
		require.NoError(t, err)
	}
	index, err := NewIdentityIndex(claims, e.svc)
	require.NoError(t, err)
	_, err = index.Record(ctx, IdentityUser, "admin", "acme")
	require.NoError(t, err)
	require.NotEmpty(t, e.identities(t))
	e.log = nil
}

// identities are the keys of the outside store that hold a claim of "acme".
func (e *undoEnv) identities(t *testing.T) []string {
	t.Helper()
	keys, err := e.out.List(context.Background(), "")
	require.NoError(t, err)
	return slices.DeleteFunc(keys, func(key string) bool { return !strings.HasSuffix(key, string(IdentityUser)+"/admin") })
}

// undoCleanup is one cleanup of "acme" and the stamper of its claim.
type undoCleanup struct {
	e     *undoEnv
	claim []byte
	fail  map[string]error
}

func (c *undoCleanup) Stamp(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error {
	if err := held(ctx); err != nil {
		return err
	}
	assert.Equal(c.e.out.t, "acme", tenantID)
	c.claim, c.e.out.stamped = fence, true
	return errors.Join(
		c.e.out.GuardedMemoryStore.Put(ctx, homeStampKey, fence),
		c.e.out.GuardedMemoryStore.Put(ctx, lastingStampKey, fence))
}

func (c *undoCleanup) Guard(ctx context.Context, _ string) (context.Context, kvstore.Guard, error) {
	if err := c.fail["guard"]; err != nil {
		return nil, kvstore.Guard{}, err
	}
	compare := kvstore.Guard{Key: lastingStampKey, Value: c.claim}
	return context.WithValue(ctx, undoCompare{}, compare), compare, nil
}

func (c *undoCleanup) Release(ctx context.Context, tenantID string, claim, released []byte, home bool) error {
	key := lastingStampKey
	if home {
		key = homeStampKey
	}
	c.e.event("before release " + key)
	if err := c.fail[key]; err != nil {
		return err
	}
	swapped, err := c.e.out.CompareAndSwap(ctx, key, claim, released)
	if err != nil {
		return err
	}
	if !swapped && c.e.outside(key) != string(released) {
		return &ProvisionSupersededError{TenantID: tenantID}
	}
	c.e.event("after release " + key)
	return nil
}

// outside returns what the outside store holds under key.
func (e *undoEnv) outside(key string) string {
	value, err := e.out.Get(context.Background(), key)
	require.NoError(e.out.t, err)
	return string(value)
}

// cleanup takes the fence of "acme" over and stamps the claim.
func (e *undoEnv) cleanup(t *testing.T) *undoCleanup {
	t.Helper()
	c := &undoCleanup{e: e, fail: map[string]error{}}
	requireCleanupRefused(t, e.svc.(provisionGate).ProvisionCleanupRefused(c.with(context.Background()), "acme"))
	require.Equal(t, e.get(t, provisionFenceKey("acme")), string(c.claim))
	return c
}

// with returns ctx as the cleanup's.
func (c *undoCleanup) with(ctx context.Context) context.Context {
	return context.WithValue(ctx, (*ProvisionStamper)(nil), c)
}

// undo undoes the create of "acme" under the cleanup's claim.
func (c *undoCleanup) undo(ctx context.Context) error {
	return c.e.fenceHarness.undo(c.with(ctx), "acme")
}

// undoState is everything an undo could change.
type undoState struct {
	records, outside map[string]string
	barrier          bool
}

func (e *undoEnv) state(t *testing.T) undoState {
	t.Helper()
	s := undoState{records: e.snapshot(t), outside: map[string]string{}}
	require.NoError(t, e.out.Scan(context.Background(), "", func(key string, value []byte) error {
		s.outside[key] = string(value)
		return nil
	}))
	if svc, ok := e.svc.(*TenantService); ok {
		_, err := svc.registry.GetTenant("acme")
		s.barrier = err == nil
	}
	return s
}

// requireUndone asserts that c removed all of "acme", left only the undone
// tombstone and released its stamps.
func (c *undoCleanup) requireUndone(t *testing.T) {
	t.Helper()
	e := c.e
	assert.Empty(t, e.get(t, MetadataKey("acme")))
	assert.Empty(t, e.get(t, provisionFenceKey("acme")))
	assert.Empty(t, e.get(t, provisionBeatKey("acme")))
	tomb := mustReadTombstone(t, e.raw.Get, "acme")
	assert.True(t, tomb.Undone())
	assert.True(t, tomb.TornDown)
	assert.Empty(t, e.outside(credentialKey))
	assert.Empty(t, e.outside(keyspaceKey))
	assert.Empty(t, e.identities(t))
	assert.False(t, e.state(t).barrier, "the barrier is still registered")
	c.requireReleased(t, homeStampKey)
	c.requireReleased(t, lastingStampKey)
}

// requireReleased asserts that the stamp under key names c's claim and that
// nobody holds it.
func (c *undoCleanup) requireReleased(t *testing.T, key string) {
	t.Helper()
	var claim, stamp provisionFence
	require.NoError(t, json.Unmarshal(c.claim, &claim))
	require.NoError(t, json.Unmarshal([]byte(c.e.outside(key)), &stamp))
	claim.Holder = provisionHolderReleased
	assert.Equal(t, claim, stamp, key)
}

// eachUndoEnv runs fn for every service with a replicated and with a local
// outside store. open returns a new environment.
func eachUndoEnv(t *testing.T, fn func(t *testing.T, open func(t *testing.T) *undoEnv)) {
	t.Helper()
	for _, engine := range []string{"Replicated", "Local"} {
		for _, fx := range fenceHarnesses {
			t.Run(engine+"/"+fx.name, func(t *testing.T) {
				fn(t, func(t *testing.T) *undoEnv {
					return newUndoEnv(t, fx.new(t), newOutsideStore(t, engine == "Replicated"))
				})
			})
		}
	}
}

// Another cleanup takes over at every point of an undo in turn. Nothing the
// first undo does after that changes any store, and the second finishes from
// whatever the first left.
func TestUndoFencedCreate_ReplacedClaimIsRefusedAtEveryStep(t *testing.T) {
	eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
		whole := open(t)
		whole.abandon(t)
		only := whole.cleanup(t)
		require.NoError(t, only.undo(context.Background()))
		only.requireUndone(t)
		events := whole.log
		require.Equal(t, "before retire", events[0])
		require.Equal(t, "after relinquish", events[len(events)-1])

		for at, event := range events[:len(events)-1] {
			t.Run(event, func(t *testing.T) {
				e := open(t)
				e.abandon(t)
				first := e.cleanup(t)
				var second *undoCleanup
				var before undoState
				e.on = func(string) {
					if second == nil && len(e.log) == at+1 {
						second = e.cleanup(t)
						before = e.state(t)
					}
				}
				err := first.undo(context.Background())
				requireProvisionSuperseded(t, err)
				require.NotNil(t, second)
				assert.Equal(t, event, e.log[at])
				assert.Equal(t, before, e.state(t), "a step ran after the claim was replaced")
				for _, later := range e.log[at+1:] {
					assert.True(t, strings.HasPrefix(later, "before "), "%s after the claim was replaced", later)
				}
				var torn *TeardownError
				assert.Equal(t, event != "before retire", errors.As(err, &torn), "%v", err)

				before = e.state(t)
				requireProvisionSuperseded(t, first.undo(context.Background()))
				assert.Equal(t, before, e.state(t), "the replaced undo was called again and wrote")

				require.NoError(t, second.undo(context.Background()))
				second.requireUndone(t)
			})
		}
	})
}

// lateUndo is a service over a store that delivers writes late, and the same
// over the same data for the cleanup that comes after it.
type lateUndo struct {
	*undoEnv
	late *kvstoretest.LateStore
	next *undoEnv
}

// eachLateUndo runs fn on an abandoned "acme" for each service and engine.
func eachLateUndo(t *testing.T, fn func(t *testing.T, l *lateUndo)) {
	t.Helper()
	services := map[string]func(t *testing.T, late *kvstoretest.LateStore) TenantServicer{
		"standalone": func(t *testing.T, late *kvstoretest.LateStore) TenantServicer {
			svc := undoneService(t, lateBackend{late}, "node-a")
			WithUndoCleanupRoster(rosterOf("node-a"))(svc)
			return svc
		},
		"kv": func(t *testing.T, late *kvstoretest.LateStore) TenantServicer {
			return undoneKVService(t, lateKV{LateStore: late}, "node-a", rosterOf("node-a"))
		},
	}
	for _, engine := range []string{"Replicated", "Local"} {
		for name, open := range services {
			t.Run(engine+"/"+name, func(t *testing.T) {
				db, err := pebblestore.New(pebblestore.DefaultConfig(t.TempDir()))
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				inner, ok := seal.NewStorageAdapter(db).(*seal.StorageAdapter)
				require.True(t, ok)
				out := newOutsideStore(t, engine == "Replicated")
				env := func(late *kvstoretest.LateStore) *undoEnv {
					return newUndoEnv(t, &fenceHarness{svc: open(t, late), raw: inner, isolation: IsolationPrefix}, out)
				}
				l := &lateUndo{late: kvstoretest.NewLateStore(inner)}
				l.next = env(kvstoretest.NewLateStore(inner))
				l.undoEnv = env(l.late)
				l.abandon(t)
				fn(t, l)
			})
		}
	}
}

// holdAt makes c's undo give up on its next write to the metadata store after
// event ("" for its first), and returns the undo's error.
func (l *lateUndo) holdAt(c *undoCleanup, event string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hold := func() {
		held := l.late.Hold()
		go func() {
			<-held
			cancel()
		}()
	}
	if event == "" {
		hold()
	}
	l.on = func(name string) {
		if name == event {
			hold()
		}
	}
	return c.undo(ctx)
}

// The delete of the tenant's record is still on its way when its cleanup gives
// up. It applies only while the claim it was sent under holds the fence: not
// once another cleanup took over, and not once the id is another tenant's.
func TestUndoFencedCreate_LateRecordDeleteIsRefused(t *testing.T) {
	t.Run("replaced", func(t *testing.T) {
		eachLateUndo(t, func(t *testing.T, l *lateUndo) {
			err := l.holdAt(l.cleanup(t), "")
			require.ErrorIs(t, err, context.Canceled)
			second := l.next.cleanup(t)
			before := l.next.state(t)
			assert.Equal(t, []kvstoretest.LateOutcome{{Applied: false}}, l.late.Release())
			assert.Equal(t, before, l.next.state(t), "the late delete landed")
			assert.Equal(t, StatusProvisioning, l.status(t))

			require.NoError(t, second.undo(context.Background()))
			second.requireUndone(t)
		})
	})

	t.Run("id created again", func(t *testing.T) {
		eachLateUndo(t, func(t *testing.T, l *lateUndo) {
			require.ErrorIs(t, l.holdAt(l.cleanup(t), ""), context.Canceled)
			second := l.next.cleanup(t)
			require.NoError(t, second.undo(context.Background()))
			second.requireUndone(t)
			_, err := l.next.create(context.Background(), bindNothing)
			require.NoError(t, err)

			before := l.next.state(t)
			assert.Equal(t, []kvstoretest.LateOutcome{{Applied: false}}, l.late.Release())
			assert.Equal(t, before, l.next.state(t), "the late delete reached the next tenant")
			assert.Equal(t, StatusActive, l.next.status(t))
		})
	})

	// The claim still holds: the write lands, and the undo called again goes on
	// after it.
	t.Run("claim unchanged", func(t *testing.T) {
		eachLateUndo(t, func(t *testing.T, l *lateUndo) {
			c := l.cleanup(t)
			require.ErrorIs(t, l.holdAt(c, ""), context.Canceled)
			assert.Equal(t, []kvstoretest.LateOutcome{{Applied: true}}, l.late.Release())
			assert.Empty(t, l.get(t, MetadataKey("acme")))
			assert.False(t, mustReadTombstone(t, l.raw.Get, "acme").TornDown)
			l.on = nil
			require.NoError(t, c.undo(context.Background()))
			c.requireUndone(t)
		})
	})

	// The last write of an undo gives the fence up. Late, it must not take the
	// fence of the cleanup that replaced it.
	t.Run("fence delete", func(t *testing.T) {
		eachLateUndo(t, func(t *testing.T, l *lateUndo) {
			err := l.holdAt(l.cleanup(t), "after release "+lastingStampKey)
			require.ErrorIs(t, err, context.Canceled)
			second := l.next.cleanup(t)
			before := l.next.state(t)
			assert.Equal(t, []kvstoretest.LateOutcome{{Applied: false}}, l.late.Release())
			assert.Equal(t, before, l.next.state(t), "the late delete took another cleanup's fence")

			require.NoError(t, second.undo(context.Background()))
			second.requireUndone(t)
		})
	})
}

// A create under a fence has restored databases, so a catalog that cannot be
// listed, for whatever reason, stops the undo before it removes anything. An
// undo without a fence passes over a home store that never opened; this one
// does not.
func TestUndoFencedCreate_CatalogListErrorIsNeverSkipped(t *testing.T) {
	eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
		for name, listErr := range map[string]error{
			"store error":      errTestStore,
			"home unavailable": &TenantHomeUnavailableError{TenantID: "acme", Err: errTestStore},
			"home sealed":      ErrTenantSealed,
		} {
			t.Run(name, func(t *testing.T) {
				e := open(t)
				e.abandon(t)
				c := e.cleanup(t)
				before := e.state(t)
				e.databases.err = listErr

				err := c.undo(context.Background())
				var list *DatabaseListError
				require.ErrorAs(t, err, &list)
				assert.Equal(t, "acme", list.TenantID)
				require.ErrorIs(t, err, listErr)
				assert.Empty(t, e.log, "a step ran without the list of databases")
				assert.Equal(t, before, e.state(t))

				e.databases.err = nil
				require.NoError(t, c.undo(context.Background()))
				c.requireUndone(t)
			})
		}

		t.Run("databases remain", func(t *testing.T) {
			e := open(t)
			e.abandon(t)
			c := e.cleanup(t)
			before := e.state(t)
			e.databases.names = []string{"orders"}
			var remain *TenantHasDatabasesError
			require.ErrorAs(t, c.undo(context.Background()), &remain)
			assert.Equal(t, []string{"orders"}, remain.Databases)
			assert.Empty(t, e.log)
			assert.Equal(t, before, e.state(t))
		})
	})
}

// The fence goes last. Until every stamp is released the tenant keeps it, and
// a write sent under the claim is refused once its stamp is released.
func TestUndoFencedCreate_StampsAreReleasedBeforeTheFenceGoes(t *testing.T) {
	eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
		t.Run("order", func(t *testing.T) {
			e := open(t)
			e.abandon(t)
			c := e.cleanup(t)
			seen := 0
			e.on = func(event string) {
				switch event {
				case "home retired":
					c.requireReleased(t, homeStampKey)
					assert.Equal(t, string(c.claim), e.outside(lastingStampKey), "released before the last guarded step")
				case "before relinquish":
					seen++
					assert.Equal(t, string(c.claim), e.get(t, provisionFenceKey("acme")))
					c.requireReleased(t, homeStampKey)
					c.requireReleased(t, lastingStampKey)

					late, _, err := c.Guard(context.Background(), "acme")
					require.NoError(t, err)
					e.on = nil
					require.ErrorIs(t, e.out.remove(late, credentialKey), errCompareRefused)
				}
			}
			require.NoError(t, c.undo(context.Background()))
			assert.Equal(t, 1, seen)
			c.requireUndone(t)
		})

		for _, key := range []string{homeStampKey, lastingStampKey} {
			t.Run("not released: "+key, func(t *testing.T) {
				e := open(t)
				e.abandon(t)
				c := e.cleanup(t)
				c.fail[key] = errTestStore
				err := c.undo(context.Background())
				var torn *TeardownError
				require.ErrorAs(t, err, &torn)
				require.ErrorIs(t, err, errTestStore)
				assert.Equal(t, string(c.claim), e.get(t, provisionFenceKey("acme")), "the fence went before the stamp")
				assert.NotContains(t, e.log, "before relinquish")
				_, err = e.create(context.Background(), bindNothing)
				require.Error(t, err, "the id was free while a stamp was held")

				delete(c.fail, key)
				require.NoError(t, c.undo(context.Background()))
				c.requireUndone(t)
			})
		}
	})
}

// setRoster makes the service under test wait for the acknowledgements of
// nodes. The service itself is node-a.
func (h *fenceHarness) setRoster(t *testing.T, nodes ...string) {
	t.Helper()
	switch svc := h.svc.(type) {
	case *TenantService:
		WithUndoCleanupRoster(rosterOf(nodes...))(svc)
	case *kvTenantService:
		svc.SetUndoCleanupRoster("node-a", rosterOf(nodes...))
	default:
		t.Fatalf("no roster in %T", h.svc)
	}
}

// The batch that gives the fence up leaves the tombstone: the id stays taken
// until every node acknowledged the undo, though nothing fences it any more.
func TestUndoFencedCreate_TombstoneOutlivesTheFence(t *testing.T) {
	eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
		e := open(t)
		e.setRoster(t, "node-a", "node-b")
		e.abandon(t)
		first := e.cleanup(t)

		// The fence cannot be given up. The tombstone holds the id beside it.
		e.fail["relinquish"] = errTestStore
		require.ErrorIs(t, first.undo(context.Background()), errTestStore)
		tomb := mustReadTombstone(t, e.raw.Get, "acme")
		assert.True(t, tomb.Undone())
		assert.False(t, tomb.TornDown, "the undo was marked complete under the fence")
		assert.Equal(t, string(first.claim), e.get(t, provisionFenceKey("acme")))
		var pending *TenantUndoPendingError
		_, err := e.create(context.Background(), bindNothing)
		require.ErrorAs(t, err, &pending)

		// A new cleanup finishes and keeps the first one's tombstone.
		delete(e.fail, "relinquish")
		second := e.cleanup(t)
		require.NoError(t, second.undo(context.Background()))
		second.requireUndone(t)
		assert.Equal(t, tomb.Undo, mustReadTombstone(t, e.raw.Get, "acme").Undo)
		mustReadAck(t, e.raw.Get, "acme", "node-a")

		_, err = e.create(context.Background(), bindNothing)
		require.ErrorAs(t, err, &pending)
		assert.Equal(t, []string{"node-b"}, pending.Pending)
		require.NoError(t, e.svc.(provisionGate).ProvisionCleanupRefused(context.Background(), "acme"))

		e.put(t, undoneAckKey("acme", tomb.Undo, "node-b"), "{}")
		_, err = e.create(context.Background(), bindNothing)
		require.NoError(t, err)
		assert.Equal(t, StatusActive, e.status(t))
	})
}

// The failure of a step after the record is gone keeps the fence, says which
// step it was, and the undo called again finishes.
func TestUndoFencedCreate_FailedStepIsResumed(t *testing.T) {
	eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
		steps := map[string]any{"revoke": new(*CredentialRevocationError), "reclaim": new(*KeyspaceReclaimError), "relinquish": new(*StoreError)}
		if _, ok := open(t).svc.(*TenantService); ok {
			steps["retire-home"], steps["close-runtime"] = new(*RuntimeStopError), new(*RuntimeStopError)
		}
		for step, target := range steps {
			t.Run(step, func(t *testing.T) {
				e := open(t)
				e.abandon(t)
				c := e.cleanup(t)
				e.fail[step] = errTestStore
				err := c.undo(context.Background())
				var torn *TeardownError
				require.ErrorAs(t, err, &torn)
				assert.Equal(t, "acme", torn.TenantID)
				require.ErrorAs(t, err, target)
				require.ErrorIs(t, err, errTestStore)
				assert.Equal(t, string(c.claim), e.get(t, provisionFenceKey("acme")))

				// The stamp is released before the fence is given up, so the
				// claim that got that far ends there and a new one finishes.
				delete(e.fail, step)
				if step == "relinquish" {
					c = e.cleanup(t)
				}
				require.NoError(t, c.undo(context.Background()))
				c.requireUndone(t)
			})
		}
	})
}

// What stops an undo before it retires the tenant leaves every store as it
// was.
func TestUndoFencedCreate_RefusalsBeforeTheTenantIsRetired(t *testing.T) {
	retired, err := json.Marshal(Tombstone{ID: "acme"})
	require.NoError(t, err)
	unreadable := func(key string) func(t *testing.T, e *undoEnv, c *undoCleanup) {
		return func(_ *testing.T, e *undoEnv, _ *undoCleanup) {
			e.hooks.read = func(read string) error {
				if read == key {
					return errTestStore
				}
				return nil
			}
		}
	}
	for name, c := range map[string]struct {
		arrange func(t *testing.T, e *undoEnv, c *undoCleanup)
		target  any
	}{
		"fence unreadable":     {unreadable(provisionFenceKey("acme")), new(*StoreError)},
		"record unreadable":    {unreadable(MetadataKey("acme")), new(*StoreError)},
		"tombstone unreadable": {unreadable(tombstoneKey("acme")), new(*StoreError)},
		"batch failed":         {func(_ *testing.T, e *undoEnv, _ *undoCleanup) { e.fail["retire"] = errTestStore }, new(*StoreError)},
		"stamp unreadable":     {func(_ *testing.T, _ *undoEnv, c *undoCleanup) { c.fail["guard"] = errTestStore }, nil},
		"id retired": {func(t *testing.T, e *undoEnv, _ *undoCleanup) {
			e.put(t, tombstoneKey("acme"), string(retired))
		}, new(*TenantDeletedError)},
		"tombstone does not decode": {func(t *testing.T, e *undoEnv, _ *undoCleanup) {
			e.put(t, tombstoneKey("acme"), "{")
		}, new(*TenantDeletedError)},
		"record always changing": {func(t *testing.T, e *undoEnv, _ *undoCleanup) {
			original := e.get(t, MetadataKey("acme"))
			e.on = func(event string) {
				if event == "before retire" {
					e.put(t, MetadataKey("acme"), e.get(t, MetadataKey("acme"))+" ")
				}
			}
			t.Cleanup(func() { assert.Equal(t, original, strings.TrimRight(e.get(t, MetadataKey("acme")), " ")) })
		}, new(*ConcurrentUpdateError)},
	} {
		t.Run(name, func(t *testing.T) {
			eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
				e := open(t)
				e.abandon(t)
				cleanup := e.cleanup(t)
				c.arrange(t, e, cleanup)
				before := e.state(t)
				err := cleanup.undo(context.Background())
				require.Error(t, err)
				if c.target == nil {
					require.ErrorIs(t, err, errTestStore)
				} else {
					require.ErrorAs(t, err, c.target)
				}
				var torn *TeardownError
				assert.NotErrorAs(t, err, &torn)
				after := e.state(t)
				if name == "record always changing" {
					delete(before.records, MetadataKey("acme"))
					delete(after.records, MetadataKey("acme"))
				}
				assert.Equal(t, before, after)
			})
		})
	}
}

// A record that changed while the undo read it is read again, and one that
// does not decode does not keep the tenant.
func TestUndoFencedCreate_RetiresTheRecordAsStored(t *testing.T) {
	eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
		for name, record := range map[string]string{"changed once": "", "does not decode": "{"} {
			t.Run(name, func(t *testing.T) {
				e := open(t)
				e.abandon(t)
				c := e.cleanup(t)
				if record == "" {
					record = e.get(t, MetadataKey("acme")) + " "
				}
				tries := 0
				e.on = func(event string) {
					if event != "before retire" {
						return
					}
					if tries++; tries == 1 {
						e.put(t, MetadataKey("acme"), record)
					}
				}
				require.NoError(t, c.undo(context.Background()))
				assert.Equal(t, 2, tries)
				c.requireUndone(t)
			})
		}
	})
}

// An undo asked for a tenant it has no claim on removes nothing.
func TestUndoFencedCreate_NeedsTheClaim(t *testing.T) {
	eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
		e := open(t)
		e.abandon(t)
		before := e.state(t)

		// A cleanup that never stamped, and a stamper that cannot undo, are
		// refused as any caller is.
		requireCleanupRefused(t, (&undoCleanup{e: e}).undo(context.Background()))
		stampOnly := stamperFunc(func(context.Context, string, []byte, func(context.Context) error) error { return nil })
		requireCleanupRefused(t, e.undo(context.WithValue(context.Background(), (*ProvisionStamper)(nil), stampOnly), "acme"))
		assert.Equal(t, before, e.state(t))

		c := e.cleanup(t)
		before = e.state(t)
		require.ErrorIs(t, e.undo(c.with(context.Background()), ""), ErrEmptyTenantID)
		require.Error(t, e.undo(c.with(context.Background()), tenantid.System))
		assert.Equal(t, before, e.state(t))

		// While undone ids cannot be reused the undo would retire the id, which
		// no cleanup may do.
		setUndoGate(e.svc, func() error { return errUndoInactive })
		requireCleanupRefused(t, c.undo(context.Background()))
		assert.Equal(t, before, e.state(t))
		setUndoGate(e.svc, undoActive)

		// Neither a record nor a tombstone: nothing was ever there to undo.
		require.NoError(t, e.raw.Delete(context.Background(), MetadataKey("acme")))
		require.ErrorIs(t, c.undo(context.Background()), ErrTenantNotFound)
	})
}

// The stamper stops answering once the record is gone: the undo stops with the
// fence in place.
func TestUndoFencedCreate_StampLostAfterTheTenantIsRetired(t *testing.T) {
	eachUndoEnv(t, func(t *testing.T, open func(t *testing.T) *undoEnv) {
		e := open(t)
		e.abandon(t)
		c := e.cleanup(t)
		e.on = func(event string) {
			if event == "after retire" {
				c.fail["guard"] = errTestStore
			}
		}
		err := c.undo(context.Background())
		var torn *TeardownError
		require.ErrorAs(t, err, &torn)
		require.ErrorIs(t, err, errTestStore)
		assert.Equal(t, []string{"before retire", "after retire"}, e.log)
		assert.Equal(t, string(c.claim), e.get(t, provisionFenceKey("acme")))
	})
}

func TestRelinquishProvision_Refusals(t *testing.T) {
	const claim = `{"incarnation":"i","holder":"cleanup","claim":"1"}`
	ctx := context.Background()
	tomb, err := json.Marshal(Tombstone{ID: "acme", State: TombstoneUndone, Undo: "n"})
	require.NoError(t, err)
	undone := string(tomb)
	for name, c := range map[string]struct {
		fence, tomb string
		arrange     func(t *testing.T, h *fenceHarness)
		check       func(t *testing.T, err error)
	}{
		"replaced": {fence: `{"claim":"2"}`, tomb: undone, check: requireProvisionSuperseded},
		"no tombstone": {fence: claim, check: func(t *testing.T, err error) {
			require.ErrorIs(t, err, ErrTenantNotFound)
		}},
		"id retired": {fence: claim, tomb: `{"id":"acme"}`, check: func(t *testing.T, err error) {
			var deleted *TenantDeletedError
			require.ErrorAs(t, err, &deleted)
		}},
		"tombstone always changing": {fence: claim, tomb: undone, arrange: func(t *testing.T, h *fenceHarness) {
			h.hooks.before = func([]kvstore.KV) error {
				h.put(t, tombstoneKey("acme"), h.get(t, tombstoneKey("acme"))+" ")
				return nil
			}
		}, check: func(t *testing.T, err error) {
			var concurrent *ConcurrentUpdateError
			require.ErrorAs(t, err, &concurrent)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
				h.put(t, provisionFenceKey("acme"), c.fence)
				h.put(t, provisionBeatKey("acme"), "7")
				if c.tomb != "" {
					h.put(t, tombstoneKey("acme"), c.tomb)
				}
				if c.arrange != nil {
					c.arrange(t, h)
				}
				store, read := h.store(t)
				c.check(t, relinquishProvision(ctx, store, read, "acme", []byte(claim)))
				assert.Equal(t, c.fence, h.get(t, provisionFenceKey("acme")))
				assert.Equal(t, "7", h.get(t, provisionBeatKey("acme")))
				assert.Equal(t, c.tomb, strings.TrimRight(h.get(t, tombstoneKey("acme")), " "))
			})
		})
	}

	t.Run("no batch", func(t *testing.T) {
		backend := seal.NewMemoryBackend()
		var unavailable *ProvisionFenceUnavailableError
		require.ErrorAs(t, relinquishProvision(ctx, unfencedBackend{backend}, backend.Get, "acme", []byte(claim)), &unavailable)
	})
	t.Run("claim does not decode", func(t *testing.T) {
		_, err := releasedProvision([]byte("{"))
		var store *StoreError
		require.ErrorAs(t, err, &store)
	})
}

// plainStore is a store with a guarded batch and no other conditional write.
type plainStore struct {
	kvstore.KVStore
	provisionBatcher
}

func (plainStore) HasGuardedBatch() bool { return true }

// An identity release that cannot compare the stamp with each write is
// refused, never made without the compare.
func TestReleaseIdentitiesUnder_NeedsAStoreThatCompares(t *testing.T) {
	ctx := context.Background()
	stamp := kvstore.Guard{Key: lastingStampKey, Value: []byte("claim")}
	memory := kvstoretest.NewGuardedMemoryStore()
	require.NoError(t, memory.Put(ctx, stamp.Key, stamp.Value))
	for name, c := range map[string]struct {
		store  kvstore.KVStore
		target error
	}{
		"no batch":   {noBatchStore{memory}, &ProvisionFenceUnavailableError{TenantID: "acme"}},
		"not atomic": {plainStore{memory.MemoryKVStore, memory}, ErrIdentityStoreNotAtomic},
	} {
		t.Run(name, func(t *testing.T) {
			index, err := newLiveIdentityIndex(c.store)
			require.NoError(t, err)
			seams := &teardownSeams{identities: index.(IdentityReleaser)}
			err = seams.releaseIdentitiesUnder(ctx, "acme", stamp)
			require.ErrorContains(t, err, c.target.Error())
			keys, err := memory.List(ctx, "")
			require.NoError(t, err)
			assert.Equal(t, []string{lastingStampKey}, keys)
		})
	}
	require.NoError(t, (&teardownSeams{}).releaseIdentitiesUnder(ctx, "acme", stamp), "nothing wired")
}

// A delete of an entry that changed meanwhile is an answer; one whose stamp
// changed ends the release.
func TestStampedStore_TellsAChangedKeyFromAChangedStamp(t *testing.T) {
	ctx := context.Background()
	raw, hooks := kvstoretest.NewGuardedMemoryStore(), &storeHooks{}
	inner := hookedKV{raw, hooks}
	require.NoError(t, raw.Put(ctx, "stamp", []byte("mine")))
	require.NoError(t, raw.Put(ctx, "entry", []byte("1")))
	store := &stampedStore{AtomicKVStore: inner, batch: inner, tenantID: "acme", stamp: kvstore.Guard{Key: "stamp", Value: []byte("mine")}}

	deleted, err := store.CompareAndDelete(ctx, "entry", []byte("2"))
	require.NoError(t, err)
	assert.False(t, deleted)
	hooks.read = func(string) error { return errTestStore }
	_, err = store.CompareAndDelete(ctx, "entry", []byte("2"))
	require.ErrorIs(t, err, errTestStore)
	hooks.read = nil

	hooks.before = func([]kvstore.KV) error { return errTestStore }
	require.ErrorIs(t, store.Put(ctx, "entry", []byte("3")), errTestStore)
	_, err = store.CompareAndDelete(ctx, "entry", []byte("1"))
	require.ErrorIs(t, err, errTestStore)
	hooks.before = nil

	require.NoError(t, raw.Put(ctx, "stamp", []byte("theirs")))
	requireProvisionSuperseded(t, store.Put(ctx, "entry", []byte("3")))
	_, err = store.CompareAndDelete(ctx, "entry", []byte("1"))
	requireProvisionSuperseded(t, err)
	value, err := raw.Get(ctx, "entry")
	require.NoError(t, err)
	assert.Equal(t, "1", string(value))

	require.NoError(t, raw.Put(ctx, "stamp", []byte("mine")))
	require.NoError(t, store.Put(ctx, "entry", []byte("3")))
	deleted, err = store.CompareAndDelete(ctx, "entry", []byte("3"))
	require.NoError(t, err)
	assert.True(t, deleted)
}
