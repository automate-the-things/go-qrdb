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

package seal

// InvalidVolumeLifecycleError is returned by VolumeLifecycle.Track when the
// supplied pool name or Lockable is unusable.
type InvalidVolumeLifecycleError struct {
	Reason string
}

// Error implements the error interface.
func (e *InvalidVolumeLifecycleError) Error() string {
	return "qrdb/seal: invalid volume lifecycle registration: " + e.Reason
}

// VolumeAlreadyTrackedError is returned by VolumeLifecycle.Track when pool
// is already tracked. The caller must Untrack it first to replace it.
type VolumeAlreadyTrackedError struct {
	Pool string
}

// Error implements the error interface.
func (e *VolumeAlreadyTrackedError) Error() string {
	return "qrdb/seal: volume pool already tracked: " + e.Pool
}

// VolumeUnlockError reports that a tracked pool's Lockable volume could not
// be unlocked after a system-barrier unseal: key derivation failed, or the
// provider's Unlock itself failed. The pool is left locked; the node still
// boots and serves every tenant whose pool is unaffected.
type VolumeUnlockError struct {
	Pool string
	Err  error
}

// Error implements the error interface.
func (e *VolumeUnlockError) Error() string {
	return "qrdb/seal: volume pool " + e.Pool + " could not be unlocked: " + e.Err.Error()
}

// Unwrap supports errors.Is / errors.As against the wrapped cause.
func (e *VolumeUnlockError) Unwrap() error { return e.Err }

// VolumeKeyNoRootKeyError reports that a Lockable pool's volume key cannot be
// derived because the system barrier is in no-encryption mode (seal strategy
// none), which since go-enclave v0.13 holds no root key. The pool stays
// locked. The remedy is to enable encryption on the barrier; a pool locked
// under a key derived from an earlier release's no-encryption root key does
// not open under the new root key, so its data must be restored from a
// backup or copied off before the upgrade.
type VolumeKeyNoRootKeyError struct {
	Pool string
}

// Error implements the error interface.
func (e *VolumeKeyNoRootKeyError) Error() string {
	return "qrdb/seal: volume pool " + e.Pool + " is Lockable but the system barrier uses seal strategy none, " +
		"which holds no root key to derive a volume key from: enable encryption on the barrier to use a Lockable pool"
}

// VolumeLockError reports that a tracked pool's Lockable volume could not be
// locked while the system barrier was sealing. The system barrier's root
// key is wiped regardless; this error is reported to the caller and audited
// so the failure is visible, not swallowed.
type VolumeLockError struct {
	Pool string
	Err  error
}

// Error implements the error interface.
func (e *VolumeLockError) Error() string {
	return "qrdb/seal: volume pool " + e.Pool + " could not be locked: " + e.Err.Error()
}

// Unwrap supports errors.Is / errors.As against the wrapped cause.
func (e *VolumeLockError) Unwrap() error { return e.Err }

// VolumeLockTimeoutError reports that a tracked pool's Lock call did not
// return within VolumeLifecycle's observer timeout (WithObserverTimeout).
// The call's goroutine is abandoned, not waited for; lockAll continues to
// the remaining pools and the system barrier's root key is wiped
// regardless, so a single hung Lock can never block a node seal forever.
type VolumeLockTimeoutError struct {
	Pool string
}

// Error implements the error interface.
func (e *VolumeLockTimeoutError) Error() string {
	return "qrdb/seal: volume pool " + e.Pool + " lock timed out"
}
