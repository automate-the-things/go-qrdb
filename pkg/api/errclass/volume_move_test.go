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

package errclass

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// TestClassify_VolumeMoveErrors pins the class of every tenant-move error,
// including MoveStepError, whose class follows its cause rather than the
// cause's own row.
func TestClassify_VolumeMoveErrors(t *testing.T) {
	unavailable := &volume.PoolUnavailableError{Pool: "p", NodeID: "n1"}
	sealed := &volume.NodeSealedError{Op: "move step"}
	mismatch := &volume.ManifestMismatchError{Path: "a", Reason: "digest"}
	conflict := &volume.MoveConflictError{TenantID: "t", Reason: "busy"}

	cases := []struct {
		name string
		err  error
		want Class
	}{
		{"MoveConflictError", conflict, FailedPrecondition},
		{"TenantMovingReplicaError", &volume.TenantMovingReplicaError{TenantID: "t", FromPool: "a", ToPool: "b", State: "copying"}, FailedPrecondition},
		{"MoveToUnencryptedPoolError", &volume.MoveToUnencryptedPoolError{TenantID: "t", FromPool: "a", ToPool: "b"}, FailedPrecondition},
		{"MoveEncryptionDropUnauditedError", &volume.MoveEncryptionDropUnauditedError{TenantID: "t", FromPool: "a", ToPool: "b"}, FailedPrecondition},
		{"MoveNotFoundError", &volume.MoveNotFoundError{TenantID: "t"}, NotFound},
		{"InvalidMoveRequestError", &volume.InvalidMoveRequestError{Reason: "empty tenant"}, InvalidArgument},
		{"MoveJournalConflictError", &volume.MoveJournalConflictError{TenantID: "t"}, Aborted},
		{"ManifestMismatchError", mismatch, Internal},
		{"NodeSealedError", sealed, Unavailable},
		{"MoveStepError/PoolUnavailable", &volume.MoveStepError{Phase: "copy", Err: unavailable}, Unavailable},
		{"MoveStepError/NodeSealed", &volume.MoveStepError{Phase: "copy", Err: sealed}, Unavailable},
		{"MoveStepError/ManifestMismatch", &volume.MoveStepError{Phase: "verify", Err: mismatch}, Internal},
		{"MoveStepError/plain", &volume.MoveStepError{Phase: "copy", Err: errors.New("disk")}, Internal},
		{"MoveStepError/MoveConflict", &volume.MoveStepError{Phase: "abort", Err: conflict}, Internal},
		{"wrapped MoveStepError/PoolUnavailable", fmt.Errorf("run step: %w", &volume.MoveStepError{Phase: "copy", Err: unavailable}), Unavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.err); got != tc.want {
				t.Fatalf("Classify(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
