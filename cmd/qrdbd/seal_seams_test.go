package main

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
)

var errSealSeam = errors.New("seal seam failure")

func restoreSealSeams(t *testing.T) {
	t.Helper()
	recover0, reg0, barrier0 := recoverSystemMigrationFn, newSystemStrategyRegistryFn, newStorageBarrierFn
	sentinel0, breg0, pin0 := ensureFormatSentinelFn, newBarrierRegistryFn, newSealStorePINBackendFn
	unseal0, list0 := unsealNoneBarrierFn, listSealKeysFn
	t.Cleanup(func() {
		recoverSystemMigrationFn, newSystemStrategyRegistryFn, newStorageBarrierFn = recover0, reg0, barrier0
		ensureFormatSentinelFn, newBarrierRegistryFn, newSealStorePINBackendFn = sentinel0, breg0, pin0
		unsealNoneBarrierFn, listSealKeysFn = unseal0, list0
	})
}

// TestInitSealSubsystem_ConstructorSeamFailures drives every constructor
// error branch of initSealSubsystem and checks the typed error it returns.
func TestInitSealSubsystem_ConstructorSeamFailures(t *testing.T) {
	cases := []struct {
		name    string
		install func()
		check   func(t *testing.T, err error)
	}{
		{"recover migration", func() {
			recoverSystemMigrationFn = func(context.Context, seal.StorageBackend, *sealretire.Retirer, string, []string) error {
				return errSealSeam
			}
		}, func(t *testing.T, err error) { var e *SealBarrierError; require.ErrorAs(t, err, &e) }},
		{"strategy registry", func() {
			newSystemStrategyRegistryFn = func(seal.StrategyRegistry, int, int) (*seal.DefaultStrategyRegistry, error) {
				return nil, errSealSeam
			}
		}, func(t *testing.T, err error) { var e *SealStrategyError; require.ErrorAs(t, err, &e) }},
		{"storage barrier", func() {
			newStorageBarrierFn = func(*slog.Logger, seal.StorageBackend, seal.BarrierConfig, ...seal.SealingStrategy) (*seal.StorageBarrier, error) {
				return nil, errSealSeam
			}
		}, func(t *testing.T, err error) { var e *SealBarrierError; require.ErrorAs(t, err, &e) }},
		{"list keys", func() {
			listSealKeysFn = func(context.Context, seal.StorageBackend, string) ([]string, error) { return nil, errSealSeam }
		}, func(t *testing.T, err error) { var e *SealBarrierError; require.ErrorAs(t, err, &e) }},
		{"format sentinel", func() {
			ensureFormatSentinelFn = func(context.Context, seal.StorageBackend, bool) error { return errSealSeam }
		}, func(t *testing.T, err error) { var e *SealBarrierError; require.ErrorAs(t, err, &e) }},
		{"barrier registry", func() {
			newBarrierRegistryFn = func(*slog.Logger, *seal.StorageBarrier, ...seal.Option) (*seal.BarrierRegistry, error) {
				return nil, errSealSeam
			}
		}, func(t *testing.T, err error) { var e *BarrierRegistryError; require.ErrorAs(t, err, &e) }},
		{"pin backend", func() {
			newSealStorePINBackendFn = func(seal.StorageBackend, ...pin.LockoutOption) (pin.PINBackend, error) {
				return nil, errSealSeam
			}
		}, func(t *testing.T, err error) { var e *SealStorageError; require.ErrorAs(t, err, &e) }},
		{"unseal none barrier", func() {
			unsealNoneBarrierFn = func(context.Context, *seal.StorageBarrier) error { return errSealSeam }
		}, func(t *testing.T, err error) { require.ErrorIs(t, err, errSealSeam) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restoreSealSeams(t)
			tc.install()
			f := &startFlags{
				dataDir:      t.TempDir(),
				deploymentID: 1,
				sealConfig:   qrdbconfig.SealConfig{Strategy: "none"},
			}
			sub, err := initSealSubsystem(f, context.Background(), nil)
			require.Error(t, err)
			require.Nil(t, sub)
			tc.check(t, err)
		})
	}
}
