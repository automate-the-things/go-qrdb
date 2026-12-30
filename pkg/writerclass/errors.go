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

package writerclass

import (
	"errors"
	"fmt"
	"strings"

	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
)

// ErrRefused is the sentinel every *RefusedError matches under errors.Is.
var ErrRefused = errors.New("writer class: write refused")

// RefusedError is the typed refusal of a write from a writer that does not
// manage the object.
type RefusedError struct {
	// Op is the refused write.
	Op Op
	// Kind and Name name the object; the store that ran Check sets them.
	Kind string
	Name string
	// Held is the record stored with the object; Writer the record of the
	// refused writer.
	Held   Record
	Writer Record
}

// Error names the op, the object and both classes.
func (e *RefusedError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "writer class: %s refused", e.Op)
	if e.Kind != "" || e.Name != "" {
		fmt.Fprintf(&b, " on %s %q", e.Kind, e.Name)
	}
	fmt.Fprintf(&b, ": held by %s, writer %s", display(e.Held), display(e.Writer))
	return b.String()
}

// Is matches ErrRefused.
func (e *RefusedError) Is(target error) bool {
	return target == ErrRefused
}

// As presents the refusal as a *dberrors.QRDBError with code ErrConflict,
// not retryable: the same writer is refused again. A caller classifies it by
// code without naming this type.
func (e *RefusedError) As(target any) bool {
	qe, ok := target.(**dberrors.QRDBError)
	if !ok {
		return false
	}
	*qe = &dberrors.QRDBError{Code: dberrors.ErrConflict, Op: "writerclass." + string(e.Op), Err: e}
	return true
}

func display(r Record) string {
	if r == (Record{}) {
		return "none"
	}
	return r.text()
}
