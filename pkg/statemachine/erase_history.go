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

package statemachine

import (
	"bytes"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

const (
	// namedKeyRecordPrefix is the store key prefix of a tenant's named key
	// records (pkg/dek), the only keys whose history may be erased.
	namedKeyRecordPrefix = "__sys:dek/keys/"

	// maxNamedKeyLen bounds a named key's name in bytes, as pkg/dek does.
	maxNamedKeyLen = 128
)

// SwapErasingHistoryRefusal decodes the key of an OpSwapErasingHistory
// payload and answers whether the command must be refused because the key is
// not the record of one named key, and if so returns the refusal. An empty
// key, a prefix and any other key are refused. The decision reads only the
// committed bytes, so every replica makes the same one.
//
// Every state machine asks it before it applies the swap. One that keeps no
// revisions then applies the plain swap: it has no earlier revision to erase.
func SwapErasingHistoryRefusal(payload []byte) (sm.Result, bool, error) {
	key, _, _, err := protocol.DecodeCompareAndSwap(payload)
	if err != nil {
		return sm.Result{}, false, err
	}
	if isNamedKeyRecord(key) {
		return sm.Result{}, false, nil
	}
	return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorInvalid,
		"swap erasing history: the key is not the record of a named key")}, true, nil
}

// isNamedKeyRecord reports whether key is the store key of one named key's
// record: namedKeyRecordPrefix and a valid name, alone in the store of a
// tenant that has its own, or after "<tenant>/" in a shared one.
func isNamedKeyRecord(key []byte) bool {
	at := bytes.Index(key, []byte(namedKeyRecordPrefix))
	if at < 0 {
		return false
	}
	if at > 0 && bytes.IndexByte(key, '/') != at-1 {
		return false
	}
	if at == 1 {
		return false // "/" with no tenant before it
	}
	return isNamedKeyName(key[at+len(namedKeyRecordPrefix):])
}

// isNamedKeyName reports whether name has the shape pkg/dek gives a key name.
func isNamedKeyName(name []byte) bool {
	if len(name) == 0 || len(name) > maxNamedKeyLen {
		return false
	}
	for i, c := range name {
		alnum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !alnum && (i == 0 || (c != '.' && c != '_' && c != '-')) {
			return false
		}
	}
	return true
}

// swapErasingHistory applies an OpSwapErasingHistory entry on a state machine
// that keeps no revisions: the key check, then the plain swap.
func swapErasingHistory(payload []byte, revision uint64, swap func([]byte, uint64) (sm.Result, error)) (sm.Result, error) {
	res, refused, err := SwapErasingHistoryRefusal(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "swap_erasing_history: " + err.Error()}
	}
	if refused {
		return res, nil
	}
	return swap(payload, revision)
}

func (k *KVStateMachine) handleSwapErasingHistory(payload []byte, revision uint64) (sm.Result, error) {
	return swapErasingHistory(payload, revision, k.handleCompareAndSwap)
}

func (r *RegularStateMachine) handleSwapErasingHistory(payload []byte, revision uint64) (sm.Result, error) {
	return swapErasingHistory(payload, revision, r.handleCompareAndSwap)
}

func (f *FastStateMachine) handleSwapErasingHistory(payload []byte, revision uint64) (sm.Result, error) {
	return swapErasingHistory(payload, revision, f.handleCompareAndSwap)
}
