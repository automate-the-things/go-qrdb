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

package lifecyclerequest

// Reason is why a source asks. The reasons are a fixed list; each source names
// those it may give.
type Reason string

const (
	// ReasonBilling is an unpaid or ended account.
	ReasonBilling Reason = "billing"
	// ReasonAbuse is use against the operator's terms.
	ReasonAbuse Reason = "abuse"
	// ReasonSecurity is a threat to the target or from it.
	ReasonSecurity Reason = "security"
	// ReasonLegal is an order or a duty under law.
	ReasonLegal Reason = "legal"
	// ReasonOwnerRequest is the wish of the target's own owner.
	ReasonOwnerRequest Reason = "owner-request"
	// ReasonOperator is a decision of who runs the deployment.
	ReasonOperator Reason = "operator"
)

// allReasons returns the fixed list.
func allReasons() []Reason {
	return []Reason{
		ReasonBilling, ReasonAbuse, ReasonSecurity,
		ReasonLegal, ReasonOwnerRequest, ReasonOperator,
	}
}
