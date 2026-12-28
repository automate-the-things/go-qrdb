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

package vector

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	filestore "github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// TestBarrierSealed_RecognisesEverySealedRefusal: the vector adapter treats the
// storage packages' sealed refusals exactly like pkg/seal's own sentinels.
func TestBarrierSealed_RecognisesEverySealedRefusal(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{seal.ErrSealed, true},
		{seal.ErrBarrierSealed, true},
		{quiesce.ErrSealing, true},
		{&filestore.SealedError{Err: quiesce.ErrSealing}, true},
		{&pebblestore.SealedError{Err: pebblestore.ErrBarrierSealed}, true},
		{fmt.Errorf("put: %w", &filestore.SealedError{Err: quiesce.ErrSealing}), true},
		{fmt.Errorf("put: %w", &pebblestore.SealedError{Err: pebblestore.ErrBarrierSealed}), true},
		{errors.New("disk full"), false},
		{nil, false},
	}
	for _, tc := range cases {
		if got := barrierSealed(tc.err); got != tc.want {
			t.Errorf("barrierSealed(%v) = %v; want %v", tc.err, got, tc.want)
		}
	}
}
