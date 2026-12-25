// Copyright (c) 2026 Jeremy Hahn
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

package ceremony

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// failOnceBackend fails the first write of one key. With keep set the write
// reaches the store before the error is reported: an ambiguous write.
type failOnceBackend struct {
	seal.StorageBackend
	key    string
	keep   bool
	err    error
	failed bool
}

func (b *failOnceBackend) fails(key string) bool {
	if b.failed || key != b.key {
		return false
	}
	b.failed = true
	return true
}

func (b *failOnceBackend) Put(ctx context.Context, key string, data []byte) error {
	if !b.fails(key) {
		return b.StorageBackend.Put(ctx, key, data)
	}
	if b.keep {
		if err := b.StorageBackend.Put(ctx, key, data); err != nil {
			return err
		}
	}
	return b.err
}

func (b *failOnceBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if !b.fails(key) {
		return b.StorageBackend.PutIfAbsent(ctx, key, data)
	}
	if b.keep {
		if _, err := b.StorageBackend.PutIfAbsent(ctx, key, data); err != nil {
			return false, err
		}
	}
	return false, b.err
}

// TestInitialize_SystemBarrier_FailedWriteSealsAndRetryConverges proves a
// store write that fails while a single-admin ceremony initializes the system
// barrier leaves the barrier sealed and the ceremony awaiting, and that a
// retry on the same process with the same secret completes, with the system SO
// record written.
func TestInitialize_SystemBarrier_FailedWriteSealsAndRetryConverges(t *testing.T) {
	const rootKeyPath = "test/root-key"
	cases := map[string]failOnceBackend{
		"root key not stored":             {key: rootKeyPath},
		"root key stored, error returned": {key: rootKeyPath, keep: true},
		"metadata not stored":             {key: rootKeyPath + ".meta"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			tc.StorageBackend = seal.NewMemoryBackend()
			tc.err = errors.New("disk full")
			barrier, err := seal.NewStorageBarrier(testLogger(), &tc,
				seal.BarrierConfig{RootKeyPath: rootKeyPath}, seal.NewDeferredSoftwareStrategy())
			require.NoError(t, err)
			svc := newTestCeremonyService(t, defaultConfig(), barrier)
			ca := newMockCA(t)
			initialize := func() (*InitResult, error) {
				secret, berr := secure.NewBufferFromBytes([]byte("test-master-password"))
				require.NoError(t, berr)
				adminCSR, _ := generateCSRPEM(t, "ignored-cn")
				soCSR, _ := generateCSRPEM(t, "ignored-too")
				opts := defaultInitOpts()
				opts.Secret = secret
				opts.AdminGenerate = false
				opts.AdminCSRPEM = adminCSR
				opts.SOUsername = "secofficer"
				opts.SOCSRPEM = soCSR
				return svc.Initialize(ctx, ca, opts)
			}

			_, err = initialize()
			require.ErrorIs(t, err, tc.err)
			requireRecoverable(t, barrier, svc)

			res, err := initialize()
			require.NoError(t, err, "a retry with the same secret must complete")
			requireSOHandedOff(t, barrier, svc, res)
		})
	}
}

// TestInitializeShamir_FailedWriteCanBeCompleted proves a store write that
// fails after a Shamir initialization's root key may be stored leaves a barrier
// that can be initialized: the enrolled holders then claim their shares, and a
// quorum of them opens it.
func TestInitializeShamir_FailedWriteCanBeCompleted(t *testing.T) {
	const rootKeyPath = "test/root-key"
	cases := map[string]failOnceBackend{
		"root key stored, error returned": {key: rootKeyPath, keep: true},
		"metadata not stored":             {key: rootKeyPath + ".meta"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			tc.StorageBackend = seal.NewMemoryBackend()
			tc.err = errors.New("disk full")
			e := &holderEnv{t: t, backend: &tc, ca: testCA(t), pins: pintest.NewBackend(t), factors: testFactors(t)}
			e.barrier = shamirBarrier(t, &tc, 2, 3)
			e.svc = e.newService(e.barrier)
			a, b, c := newHolder(t, "alice", ""), newHolder(t, "bob", ""), newHolder(t, "carol", "")
			e.register(seal.DomainUnseal, a, b, c)

			_, err := e.barrier.InitializeShamir(ctx, "")
			require.ErrorIs(t, err, tc.err)
			require.True(t, tc.failed, "the injected write failure was not reached")
			require.True(t, e.barrier.IsSealed())

			_, err = e.barrier.InitializeShamir(ctx, "")
			require.NoError(t, err, "the initialization must be completable")
			for _, h := range []*testHolder{a, b, c} {
				e.claim(seal.DomainUnseal, h)
			}
			restarted, svc := e.restart(2, 3)
			for _, h := range []*testHolder{a, c} {
				_, err := e.submit(svc, restarted, seal.DomainUnseal, seal.OpUnseal, h, "")
				require.NoError(t, err, h.username)
			}
			require.False(t, restarted.IsSealed())
		})
	}
}
