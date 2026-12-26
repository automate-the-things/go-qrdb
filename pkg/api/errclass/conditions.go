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

package errclass

// Condition is one sample of one classification rule: an error the rule must
// recognise, and the class it assigns. The rules carry their own samples, so
// Conditions is the whole table in a form a cross-package conformance check
// can iterate -- in particular the transport parity test, which has to live
// outside this package because every transport imports it.
type Condition struct {
	// Row is the rule's name: the type or sentinel it recognises.
	Row string
	// Sample is an error the row must classify.
	Sample error
	// Want is the class the row assigns.
	Want Class
}

// Conditions lists every sample of every rule, in table order.
//
// Want is read from the rule itself rather than from Classify, so a rule that
// an earlier rule shadows shows up as a disagreement instead of agreeing with
// its own shadow.
func Conditions() []Condition {
	var out []Condition
	for _, r := range rules {
		for _, s := range r.samples {
			c, _ := r.classify(s)
			out = append(out, Condition{Row: r.name, Sample: s, Want: c})
		}
	}
	return out
}

// RuleCount reports how many rules the table has, so a caller iterating
// Conditions can hold a discovery floor.
func RuleCount() int { return len(rules) }
