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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
)

// TestMVCCKVService_RangeRefusesOpenEnd pins that an MVCC service read
// refuses lock.WithOpenEnd before it reads, rather than answering a point
// lookup for a nil end: the query it sends cannot carry an open end.
func TestMVCCKVService_RangeRefusesOpenEnd(t *testing.T) {
	host := &mockHost{}
	svc := NewMVCCKVService(host, 1)
	ctx := context.Background()

	if _, _, _, err := svc.Range(ctx, []byte("a"), nil, lock.WithOpenEnd()); !errors.Is(err, ErrRangeOpenEndUnsupported) {
		t.Fatalf("Range with WithOpenEnd = %v, want ErrRangeOpenEndUnsupported", err)
	}
	if _, _, _, err := svc.RangeWithConsistency(ctx, []byte("a"), nil, consistency.ReadOptions{}, lock.WithOpenEnd()); !errors.Is(err, ErrRangeOpenEndUnsupported) {
		t.Fatalf("RangeWithConsistency with WithOpenEnd = %v, want ErrRangeOpenEndUnsupported", err)
	}
}
