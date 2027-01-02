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

//go:build unix

package service

import (
	"context"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A pipe at the audit path is refused at once: a capture that waited for its
// writer would hold the node's write fence for ever.
func TestCapture_PipeAtTheAuditPathIsRefusedWithoutBlocking(t *testing.T) {
	trail := filepath.Join(t.TempDir(), "audit.trail")
	require.NoError(t, syscall.Mkfifo(trail, 0o600))
	released := make(chan struct{})
	fence := BackupFenceFunc(func(context.Context) (func(), error) { return func() { close(released) }, nil })
	p := NewLocalUnitProvider(fence, fixedSources(tenantSource("acme", storeWith(t, "k"))), trail)

	done := make(chan error, 1)
	go func() {
		_, err := p.Capture(context.Background(), nil)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "not a regular file")
	case <-time.After(10 * time.Second):
		t.Fatal("the capture waits for the pipe's writer")
	}
	<-released
}
