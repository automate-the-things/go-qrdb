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

package sdk

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/writerclass"
)

// TestWriterClassReexport: a refusal of the one-manager check is matched and
// read with the SDK's names alone.
func TestWriterClassReexport(t *testing.T) {
	for got, want := range map[WriterClass]string{
		WriterClassSeed:       "seed",
		WriterClassAPI:        "api",
		WriterClassDescriptor: "descriptor",
		WriterClassController: "controller",
	} {
		if string(got) != want {
			t.Errorf("writer class = %q, want %q", got, want)
		}
	}

	held := WriterRecord{
		Class: WriterClassController,
		Owner: WriterOwnerReference{Kind: "service", Name: "web"},
	}
	writer := WriterRecord{Class: WriterClassAPI}
	for op, want := range map[WriterOp]string{
		WriterOpCreate: "create",
		WriterOpUpdate: "update",
		WriterOpDelete: "delete",
		WriterOpPrune:  "prune",
	} {
		if string(op) != want {
			t.Errorf("writer op = %q, want %q", op, want)
		}
		if err := writerclass.Check(held, held, op); err != nil {
			t.Errorf("%s by the manager: %v", op, err)
		}

		err := fmt.Errorf("store: %w", writerclass.Check(held, writer, op))
		var refused *WriterRefusedError
		if !errors.As(err, &refused) {
			t.Fatalf("%s: errors.As(%v, *WriterRefusedError) = false", op, err)
		}
		if refused.Op != op || refused.Held != held || refused.Writer != writer {
			t.Errorf("%s: refusal = %+v, want held %+v, writer %+v", op, refused, held, writer)
		}
		if !errors.Is(err, ErrWriterClassRefused) {
			t.Errorf("%s: errors.Is(err, ErrWriterClassRefused) = false", op)
		}
		if !IsErrorCode(err, ErrConflict) {
			t.Errorf("%s: IsErrorCode(err, ErrConflict) = false", op)
		}
		if IsRetryable(err) {
			t.Errorf("%s: IsRetryable(err) = true", op)
		}
	}
}
