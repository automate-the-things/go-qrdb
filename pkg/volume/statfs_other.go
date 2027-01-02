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

//go:build !linux && !darwin

package volume

// statfsUnsupportedError reports that this platform has no statfs(2)
// equivalent wired up. qrdb's supported server platforms are linux and
// darwin; this exists so an unsupported build still typechecks and fails
// loudly rather than reporting fabricated numbers.
type statfsUnsupportedError struct{}

func (e *statfsUnsupportedError) Error() string {
	return "volume: disk usage is not implemented on this platform"
}

// statfsUsage has no implementation on this platform.
func statfsUsage(_ string) (Usage, error) {
	return Usage{}, &statfsUnsupportedError{}
}
