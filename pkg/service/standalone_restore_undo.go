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
	"bytes"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// undoValue is one key's value at a point of a restore: held reports
// whether the key existed, val is its value when it did.
type undoValue struct {
	val  []byte
	held bool
}

// undoBatch is the batch a restore stages a unit's home-store records in.
// It passes every write through and remembers, per key, the value the key
// held before the restore first wrote it and the value the restore left in
// it, so a restore that fails after the batch commits takes its records
// back out of a store that already held other records.
type undoBatch struct {
	storage.Batch
	order  []string
	prior  map[string]undoValue
	staged map[string]undoValue
}

func newUndoBatch(b storage.Batch) *undoBatch {
	return &undoBatch{Batch: b, prior: map[string]undoValue{}, staged: map[string]undoValue{}}
}

// note records key's value before its first write, read through the batch
// so it is the value the store held when the restore began.
func (u *undoBatch) note(key []byte) error {
	k := string(key)
	if _, ok := u.prior[k]; ok {
		return nil
	}
	val, err := u.Batch.Get(key)
	if err != nil {
		return err
	}
	u.prior[k] = undoValue{val: bytes.Clone(val), held: val != nil}
	u.order = append(u.order, k)
	return nil
}

func (u *undoBatch) Set(key, value []byte) error {
	if err := u.note(key); err != nil {
		return err
	}
	if err := u.Batch.Set(key, value); err != nil {
		return err
	}
	u.staged[string(key)] = undoValue{val: bytes.Clone(value), held: true}
	return nil
}

func (u *undoBatch) Delete(key []byte) error {
	if err := u.note(key); err != nil {
		return err
	}
	if err := u.Batch.Delete(key); err != nil {
		return err
	}
	u.staged[string(key)] = undoValue{}
	return nil
}

func (u *undoBatch) DeleteRange(start, end []byte) error {
	it := u.Batch.NewIterator(&storage.IteratorOptions{LowerBound: start, UpperBound: end, OnlyKeys: true})
	var keys [][]byte
	for ok := it.SeekToFirst(); ok; ok = it.Next() {
		keys = append(keys, bytes.Clone(it.Key()))
	}
	iterErr := it.Error()
	_ = it.Close()
	if iterErr != nil {
		return iterErr
	}
	for _, k := range keys {
		if err := u.note(k); err != nil {
			return err
		}
	}
	if err := u.Batch.DeleteRange(start, end); err != nil {
		return err
	}
	for _, k := range keys {
		u.staged[string(k)] = undoValue{}
	}
	return nil
}

// revert puts back, in one batch, the value every key held before the
// restore. A key whose value is no longer the one the restore left (a
// write the lifted fence let through) keeps that newer value.
func (u *undoBatch) revert(st storage.Storage) error {
	b := st.Batch()
	defer func() { _ = b.Close() }()
	changed := false
	for _, k := range u.order {
		left, ok := u.staged[k]
		if !ok {
			continue
		}
		cur, err := st.Get([]byte(k))
		if err != nil {
			return err
		}
		if (cur != nil) != left.held || (left.held && !bytes.Equal(cur, left.val)) {
			continue
		}
		before := u.prior[k]
		switch {
		case before.held:
			err = b.Set([]byte(k), before.val)
		case left.held:
			err = b.Delete([]byte(k))
		default:
			continue
		}
		if err != nil {
			_ = b.Rollback()
			return err
		}
		changed = true
	}
	if !changed {
		return nil
	}
	return b.Commit()
}
