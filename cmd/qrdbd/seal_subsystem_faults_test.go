package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// The seal subsystem refuses a seal configuration it cannot honour before
// any barrier is built, naming the part of the configuration at fault.
func TestInitSealSubsystem_ConfigRefusals(t *testing.T) {
	ctx := context.Background()

	blocked := t.TempDir()
	if err := os.WriteFile(filepath.Join(blocked, "seal"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	var se *SealStorageError
	if s, err := initSealSubsystem(&startFlags{dataDir: blocked}, ctx, nil); s != nil || !errors.As(err, &se) {
		t.Fatalf("seal dir over a file = %v, %v; want *SealStorageError", s, err)
	}

	var be *SealBarrierError
	f := &startFlags{dataDir: t.TempDir(), sealConfig: qrdbconfig.SealConfig{DrainTimeout: "bogus"}}
	if s, err := initSealSubsystem(f, ctx, nil); s != nil || !errors.As(err, &be) {
		t.Fatalf("unparseable drain timeout = %v, %v; want *SealBarrierError", s, err)
	}

	for name, cfg := range map[string]qrdbconfig.SealConfig{
		"unknown strategy":     {Strategy: "nope"},
		"shamir bad share ttl": {Strategy: "shamir", ShamirThreshold: 2, ShamirTotal: 3, ShareTTL: "bogus"},
		"shamir bad threshold": {Strategy: "shamir", ShamirThreshold: 5, ShamirTotal: 3},
	} {
		t.Run(name, func(t *testing.T) {
			var ste *SealStrategyError
			f := &startFlags{dataDir: t.TempDir(), sealConfig: cfg}
			if s, err := initSealSubsystem(f, ctx, nil); s != nil || !errors.As(err, &ste) {
				t.Fatalf("initSealSubsystem(%+v) = %v, %v; want *SealStrategyError", cfg, s, err)
			}
		})
	}
}
