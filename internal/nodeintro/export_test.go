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

package nodeintro

import "net/http"

// The waits of a Waiter, for tests that drive it with a fake clock.
const (
	RenewInterval   = renewInterval
	RetryFirst      = retryFirst
	RefusedInterval = refusedInterval
)

// SetServerName makes c expect name in a server's certificate in place of the
// address it dials.
func SetServerName(c *Client, name string) {
	c.http.Transport.(*http.Transport).TLSClientConfig.ServerName = name
}
