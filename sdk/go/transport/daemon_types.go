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

package transport

import "context"

// DaemonStatus represents the status of the qrdbd daemon process.
type DaemonStatus struct {
	Running bool   `json:"running"`
	PID     int    `json:"pid,omitempty"`
	LogFile string `json:"logFile,omitempty"`
}

// DaemonClient provides lifecycle management for the qrdbd daemon process.
type DaemonClient interface {
	// StartDaemon starts the qrdbd daemon process.
	StartDaemon(ctx context.Context, configPath string) error

	// StopDaemon stops the qrdbd daemon process.
	StopDaemon(ctx context.Context) error

	// RestartDaemon restarts the qrdbd daemon process.
	RestartDaemon(ctx context.Context, configPath string) error

	// DaemonStatus returns the current status of the daemon.
	DaemonStatus(ctx context.Context) (*DaemonStatus, error)

	// DaemonLogs returns the last N lines of daemon logs.
	DaemonLogs(ctx context.Context, maxLines int) (string, error)
}
