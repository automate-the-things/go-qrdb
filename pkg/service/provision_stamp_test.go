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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const (
	olderFence = `{"incarnation":"i","holder":"import","claim":"1"}`
	newerFence = `{"incarnation":"i","holder":"cleanup","claim":"2"}`
)

// underStamp returns ctx with the write guard of tenantID's fence.
func underStamp(t *testing.T, ctx context.Context, tenantID, fence string) context.Context {
	t.Helper()
	guard, err := ProvisionStampGuard(tenantID, []byte(fence))
	require.NoError(t, err)
	return WithWriteGuard(ctx, guard)
}

// hookedKV runs hook after the first Get, between the stamp service's read
// and its write.
type hookedKV struct {
	*KVService
	hook func()
}

func (k *hookedKV) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := k.KVService.Get(ctx, key)
	if hook := k.hook; hook != nil {
		k.hook = nil
		hook()
	}
	return value, err
}

func TestProvisionStampService_GuardHoldsOnlyForTheStampedBytes(t *testing.T) {
	ctx := context.Background()
	for name, open := range groupMachines() {
		t.Run(name, func(t *testing.T) {
			kv := NewKVService(newLateApplyHost(open()), 1)
			stamps := NewProvisionStampService(kv)
			refused := func(tenantID, fence string) {
				t.Helper()
				before := groupSnapshot(t, kv)
				err := kv.Put(underStamp(t, ctx, tenantID, fence), "k", []byte("refused"))
				var want *WriteGuardRefusedError
				require.ErrorAs(t, err, &want)
				assert.Equal(t, ProvisionStampKey(tenantID), want.Key)
				assert.ErrorIs(t, err, ErrNotStored)
				assert.Equal(t, before, groupSnapshot(t, kv))
			}

			refused("acme", olderFence) // no stamp yet

			require.NoError(t, stamps.Stamp(ctx, "acme", []byte(olderFence)))
			require.NoError(t, stamps.Stamp(ctx, "acme", []byte(olderFence)), "stamping again")
			require.NoError(t, kv.Put(underStamp(t, ctx, "acme", olderFence), "k", []byte("older")))
			refused("acme", newerFence)
			refused("acme", olderFence[:len(olderFence)-1])
			refused("acme2", olderFence)

			require.NoError(t, stamps.Stamp(ctx, "acme", []byte(newerFence)))
			require.NoError(t, kv.Put(underStamp(t, ctx, "acme", newerFence), "k", []byte("newer")))
			refused("acme", olderFence)

			assert.Equal(t, map[string]string{
				ProvisionStampKey("acme"): newerFence,
				"k":                       "newer",
			}, groupSnapshot(t, kv))
		})
	}
}

// A write made under an older stamp whose caller gave up reaches the group
// after the stamp was swapped. The state machine refuses it; under the stamp
// it was made with, the same command lands.
func TestProvisionStampService_LateWriteAfterStampSwapIsRefused(t *testing.T) {
	writes := map[string]func(ctx context.Context, kv *KVService) error{
		"Put": func(ctx context.Context, kv *KVService) error { return kv.Put(ctx, "acme/k", []byte("late")) },
		"PutIfAbsent": func(ctx context.Context, kv *KVService) error {
			_, err := kv.PutIfAbsent(ctx, "acme/new", []byte("late"))
			return err
		},
		"CompareAndSwap": func(ctx context.Context, kv *KVService) error {
			_, err := kv.CompareAndSwap(ctx, "acme/k", []byte("seed"), []byte("late"))
			return err
		},
		"CompareAndDelete": func(ctx context.Context, kv *KVService) error {
			_, err := kv.CompareAndDelete(ctx, "acme/k", []byte("seed"))
			return err
		},
		"Delete": func(ctx context.Context, kv *KVService) error { return kv.Delete(ctx, "acme/k") },
		"DeleteRange": func(ctx context.Context, kv *KVService) error {
			return kv.DeleteRange(ctx, []byte("acme/"), []byte("acme0"))
		},
	}
	ctx := context.Background()
	for machine, open := range groupMachines() {
		for verb, write := range writes {
			for _, swapped := range []bool{false, true} {
				name := machine + "/" + verb + "/stamp unchanged"
				if swapped {
					name = machine + "/" + verb + "/stamp swapped"
				}
				t.Run(name, func(t *testing.T) {
					host := newLateApplyHost(open())
					kv, ok := NewKVService(host, 1).(*KVService)
					require.True(t, ok)
					stamps := NewProvisionStampService(kv)
					require.NoError(t, kv.Put(ctx, "acme/k", []byte("seed")))
					require.NoError(t, stamps.Stamp(ctx, "acme", []byte(olderFence)))

					host.hold(func(ended context.Context) {
						require.ErrorIs(t, write(underStamp(t, ended, "acme", olderFence), kv), context.Canceled)
					})
					if swapped {
						require.NoError(t, stamps.Stamp(ctx, "acme", []byte(newerFence)))
					}

					before := groupSnapshot(t, kv)
					results := host.release(t)
					require.Len(t, results, 1)
					key, refused := protocol.DecodeGuardRefusal(results[0].Data)
					assert.Equal(t, swapped, refused)
					if swapped {
						assert.Equal(t, ProvisionStampKey("acme"), string(key))
						assert.Equal(t, before, groupSnapshot(t, kv), "a write under the older stamp landed")
						return
					}
					assert.NotEqual(t, before, groupSnapshot(t, kv), "a write under the current stamp was lost")
				})
			}
		}
	}
}

// A stamp is written over the bytes its holder read and over no others,
// whether another holder stamps in between or the stamp itself arrives late.
func TestProvisionStampService_StampDoesNotReplaceASuccessor(t *testing.T) {
	const firstFence = `{"incarnation":"i","holder":"create","claim":"0"}`
	ctx := context.Background()
	for name, open := range groupMachines() {
		for _, stamped := range []bool{false, true} {
			sub := name + "/first stamp"
			if stamped {
				sub = name + "/swap"
			}
			t.Run(sub, func(t *testing.T) {
				host := newLateApplyHost(open())
				kv := NewKVService(host, 1)
				raw, ok := kv.(*KVService)
				require.True(t, ok)
				stamps := NewProvisionStampService(kv)
				if stamped {
					require.NoError(t, stamps.Stamp(ctx, "acme", []byte(firstFence)))
				}

				host.hold(func(ended context.Context) {
					require.ErrorIs(t, stamps.Stamp(ended, "acme", []byte(olderFence)), context.Canceled)
				})
				raced := NewProvisionStampService(&hookedKV{KVService: raw, hook: func() {
					require.NoError(t, stamps.Stamp(ctx, "acme", []byte(newerFence)))
				}})
				var superseded *tenant.ProvisionSupersededError
				require.ErrorAs(t, raced.Stamp(ctx, "acme", []byte(olderFence)), &superseded)
				assert.Equal(t, "acme", superseded.TenantID)

				host.release(t)
				assert.Equal(t, map[string]string{ProvisionStampKey("acme"): newerFence}, groupSnapshot(t, kv))
			})
		}
	}
}

// A create that lost its fence does not get its stamp back, and one that did
// not lose it is stamped over by a later create.
func TestProvisionStampService_OnlyACleanupReplacesACleanup(t *testing.T) {
	const successor = `{"incarnation":"i","holder":"cleanup","claim":"3"}`
	const released = `{"incarnation":"i","holder":"released","claim":"3"}`
	ctx := context.Background()
	kv := NewKVService(newLateApplyHost(groupMachines()["KVStateMachine"]()), 1)
	stamps := NewProvisionStampService(kv)
	require.NoError(t, stamps.Stamp(ctx, "acme", []byte(newerFence)))
	var superseded *tenant.ProvisionSupersededError
	require.ErrorAs(t, stamps.Stamp(ctx, "acme", []byte(olderFence)), &superseded)
	assert.Equal(t, map[string]string{ProvisionStampKey("acme"): newerFence}, groupSnapshot(t, kv))

	require.NoError(t, stamps.Stamp(ctx, "acme", []byte(successor)))
	require.NoError(t, kv.Put(ctx, ProvisionStampKey("acme"), []byte(released)))
	require.NoError(t, stamps.Stamp(ctx, "acme", []byte(olderFence)))
	assert.Equal(t, map[string]string{ProvisionStampKey("acme"): olderFence}, groupSnapshot(t, kv))
}

// groupStamp is the stamp of "acme" in the group kv writes.
func groupStamp(kv ReclaimKV) stampRecord {
	return stampRecord{store: kv, read: func(ctx context.Context) ([]byte, error) {
		value, _, err := readMarker(ctx, kv, ProvisionStampKey("acme"))
		return value, err
	}}
}

func TestStampRecord_TakeOver(t *testing.T) {
	const lateImport = `{"incarnation":"i","holder":"import","claim":"9"}`
	const successor = `{"incarnation":"i","holder":"cleanup","claim":"3"}`
	ctx := context.Background()
	stillHeld := func(context.Context) error { return nil }
	taken := &tenant.ProvisionSupersededError{TenantID: "acme"}
	for name, open := range groupMachines() {
		t.Run(name, func(t *testing.T) {
			host := newLateApplyHost(open())
			raw, ok := NewKVService(host, 1).(*KVService)
			require.True(t, ok)
			stamps := NewProvisionStampService(raw)
			requireStamp := func(want string) {
				t.Helper()
				assert.Equal(t, map[string]string{ProvisionStampKey("acme"): want}, groupSnapshot(t, raw))
			}

			// The import it was taken from stamps in between, first an
			// unstamped group and then a stamped one.
			for range 2 {
				require.NoError(t, raw.Delete(ctx, ProvisionStampKey("acme")))
				hooked := &hookedKV{KVService: raw}
				hooked.hook = func() {
					require.NoError(t, stamps.Stamp(ctx, "acme", []byte(olderFence)))
					hooked.hook = func() { require.NoError(t, stamps.Stamp(ctx, "acme", []byte(lateImport))) }
				}
				require.NoError(t, groupStamp(hooked).takeOver(ctx, "acme", []byte(newerFence), stillHeld))
				requireStamp(newerFence)
			}
			require.NoError(t, groupStamp(raw).takeOver(ctx, "acme", []byte(newerFence), func(context.Context) error {
				t.Error("asked for a stamp that is there")
				return nil
			}))

			// A cleanup that lost the fence replaces nothing, whether it asks
			// after its successor stamped or its swap arrives after that.
			host.hold(func(ended context.Context) {
				require.ErrorIs(t, groupStamp(raw).takeOver(ended, "acme", []byte(lateImport), stillHeld), context.Canceled)
			})
			require.NoError(t, groupStamp(raw).takeOver(ctx, "acme", []byte(successor), stillHeld))
			host.release(t)
			requireStamp(successor)
			require.ErrorIs(t, groupStamp(raw).takeOver(ctx, "acme", []byte(newerFence), func(context.Context) error { return taken }), taken)
			requireStamp(successor)

		})
	}

	t.Run("gives up with its context", func(t *testing.T) {
		ended, cancel := context.WithCancel(ctx)
		contended := groupStamp(NewKVService(newLateApplyHost(groupMachines()["KVStateMachine"]()), 1))
		contended.store = losingStore{cancel}
		require.ErrorIs(t, contended.takeOver(ended, "acme", []byte(newerFence), stillHeld), context.Canceled)
	})
}

// losingStore loses every swap, and its caller gives up meanwhile.
type losingStore struct{ giveUp func() }

func (s losingStore) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	s.giveUp()
	return false, nil
}

func (s losingStore) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	s.giveUp()
	return false, nil
}

func TestProvisionStampService_RefusedWhenGuardsNotEnforced(t *testing.T) {
	ctx := context.Background()
	for name, open := range groupMachines() {
		t.Run(name, func(t *testing.T) {
			host := newLateApplyHost(open())
			host.unenforced = true
			kv := NewKVService(host, 1)
			var unavailable *tenant.ProvisionFenceUnavailableError
			require.ErrorAs(t, NewProvisionStampService(kv).Stamp(ctx, "acme", []byte(olderFence)), &unavailable)
			assert.Equal(t, "acme", unavailable.TenantID)

			// A service that cannot report is refused although its group
			// enforces guards.
			host.unenforced = false
			silent := struct{ ReclaimKV }{kv}
			require.ErrorAs(t, NewProvisionStampService(silent).Stamp(ctx, "acme", []byte(olderFence)), &unavailable)
			assert.Empty(t, groupSnapshot(t, kv))
		})
	}
}

func TestProvisionStampService_EmptyFenceIsRefused(t *testing.T) {
	kv := NewKVService(newLateApplyHost(groupMachines()["KVStateMachine"]()), 1)
	var invalid *WriteGuardError
	require.ErrorAs(t, NewProvisionStampService(kv).Stamp(context.Background(), "acme", nil), &invalid)
	_, err := ProvisionStampGuard("acme", []byte{})
	require.ErrorAs(t, err, &invalid)
	assert.Empty(t, groupSnapshot(t, kv))
}

func TestProvisionStampService_UnreadableStampIsNotReplaced(t *testing.T) {
	unreadable := errors.New("no quorum")
	host := newLateApplyHost(groupMachines()["KVStateMachine"]())
	lookup := host.machine.lookup
	host.machine.lookup = func(interface{}) (interface{}, error) { return nil, unreadable }
	kv := NewKVService(host, 1)
	require.ErrorIs(t, NewProvisionStampService(kv).Stamp(context.Background(), "acme", []byte(olderFence)), unreadable)
	host.machine.lookup = lookup
	assert.Empty(t, groupSnapshot(t, kv))
}

func TestProvisionStampKey_IsInternal(t *testing.T) {
	assert.True(t, IsInternalKey(ProvisionStampKey("acme")))
	assert.NotEqual(t, ProvisionStampKey("acme"), ProvisionStampKey("acme2"))
}
