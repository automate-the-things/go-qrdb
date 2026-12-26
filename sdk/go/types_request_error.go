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

import "github.com/jeremyhahn/go-qrdb/sdk/go/transport"

// RequestError is returned when a request fails on any transport. Its
// RetryAfter is how long the server said to wait before a retry can succeed
// -- a throttled request, an SO PIN lockout, a rate-limited caller -- and
// zero when it named no delay; every transport, embedded included, fills it:
//
//	var reqErr *sdk.RequestError
//	if errors.As(err, &reqErr) && reqErr.RetryAfter > 0 {
//		time.Sleep(reqErr.RetryAfter)
//	}
//
// (Aliases sdk/go/transport.RequestError.)
type RequestError = transport.RequestError
