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

package permission

import "strconv"

// principalReserved maps a reserved permission to the name of the one service
// principal that may hold it. It is guarded by mu, as the registry is, so All
// and Expand read both under one lock.
var principalReserved = map[Permission]string{}

// reserveRefusedError is panicked by ReserveFor for a mark it does not accept.
type reserveRefusedError struct {
	Permission Permission
	Holder     string
	Reason     string
}

// Error returns a human-readable description naming the refused mark.
func (e *reserveRefusedError) Error() string {
	return "permission: " + strconv.Quote(string(e.Permission)) + " cannot be reserved for service principal " +
		strconv.Quote(e.Holder) + ": " + e.Reason
}

// reservedGrantError is panicked by RegisterRoleGrant for a reserved
// permission.
type reservedGrantError struct {
	Role       string
	Permission Permission
	Holder     string
}

// Error returns a human-readable description naming the refused grant.
func (e *reservedGrantError) Error() string {
	return "permission: " + string(e.Permission) + " cannot be granted to role " + strconv.Quote(e.Role) +
		": it is reserved for service principal " + strconv.Quote(e.Holder)
}

// ReserveFor marks each permission in perms as reserved for the service
// principal named holder in the system tenant: that principal may hold it and
// nothing else may. All and Expand leave a reserved permission out,
// RegisterRoleGrant and the role verbs refuse it, and the authorizer refuses
// it to every other subject whatever role, token scope, delegation or policy
// names it. The mark is not a grant: the holder still has to be given the
// permission, by its exact name.
//
// It is safe for concurrent use and is typically called from an init()
// function alongside Register. Marking a permission again for the same holder
// changes nothing.
//
// Like RegisterRoleGrant it panics on a programmer error, and a refused call
// marks nothing: a permission already reserved for another holder, one that
// has a built-in role grant, a wildcard, one inside the "ext." prefix, and a
// holder that is empty or named for a built-in role.
func ReserveFor(holder string, perms ...Permission) {
	assertNotReserved(perms)

	// roleGrantMu before mu, the order RegisterRoleGrant takes them in, so a
	// permission never ends up both granted to a role and reserved.
	roleGrantMu.Lock()
	defer roleGrantMu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	for _, p := range perms {
		refuse := func(reason string) {
			panic(&reserveRefusedError{Permission: p, Holder: holder, Reason: reason})
		}
		switch current, marked := principalReserved[p]; {
		case holder == "":
			refuse("no holder is named")
		case IsBuiltinRole(holder):
			refuse("the holder is named for a built-in role")
		case IsWildcard(p):
			refuse("a wildcard is not a permission")
		case marked && current != holder:
			refuse("it is reserved for service principal " + strconv.Quote(current))
		case len(roleGrantRegistry[p]) > 0:
			refuse("it has a built-in role grant")
		}
	}
	for _, p := range perms {
		principalReserved[p] = holder
	}
}

// ReservedHolder returns the name of the service principal p is reserved for,
// and whether p is reserved at all.
func ReservedHolder(p Permission) (string, bool) {
	mu.RLock()
	defer mu.RUnlock()
	holder, ok := principalReserved[p]
	return holder, ok
}

// assertNotPrincipalReserved panics with *reservedGrantError if any of perms
// is reserved for a service principal.
func assertNotPrincipalReserved(role string, perms []Permission) {
	for _, p := range perms {
		if holder, reserved := ReservedHolder(p); reserved {
			panic(&reservedGrantError{Role: role, Permission: p, Holder: holder})
		}
	}
}
