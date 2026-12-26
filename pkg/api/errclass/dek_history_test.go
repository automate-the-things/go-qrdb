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

package errclass

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// A destroy refused because the store cannot remove the record's earlier
// revisions is a missing capability; one refused until every member of the
// cluster can is worth a retry. Both reach a transport inside a
// *dek.StoreError.
func TestClassify_DestroyKeyHistoryRefusals(t *testing.T) {
	for want, cause := range map[Class]error{
		Unimplemented: kvstore.ErrHistoryEraseUnsupported,
		Unavailable:   &feature.NotActiveError{Feature: "key-history-erase", ShardID: 1},
	} {
		err := &dek.StoreError{TenantID: "acme", Op: "write", Err: cause}
		if got := Classify(err); got != want {
			t.Errorf("Classify(%v) = %v, want %v", err, got, want)
		}
	}
}
