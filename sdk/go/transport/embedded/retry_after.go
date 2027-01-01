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

package embedded

import (
	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// delayed returns err as a *transport.RequestError carrying the delay it
// names (errclass.RetryAfter: a throttled request, an SO PIN lockout), so an
// in-process caller reads the delay from RequestError.RetryAfter exactly as a
// network caller does. The RequestError unwraps to err, so errors.As and
// errors.Is against the refusal's own type keep working. An error that names
// no delay -- nil included -- is returned unchanged.
func delayed(method string, err error) error {
	d, ok := errclass.RetryAfter(err)
	if !ok {
		return err
	}
	return &transport.RequestError{Method: method, Err: err, RetryAfter: d}
}
