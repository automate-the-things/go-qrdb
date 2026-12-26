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

package plugin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/jeremyhahn/go-qrdb/sdk/go/plugin/manifest"
)

// SocketEnv is the environment variable in which a host gives the plugin it
// starts the path of the plugin's socket.
const SocketEnv = "PLUGIN_SOCKET"

// Main runs p as an executable of its own and is all a plugin's main function
// calls. It returns when the host has stopped the plugin. Any other end is
// logged to standard error, and the process exits with status 1.
func Main(p Plugin) {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, p, os.Getenv(SocketEnv), log)
	stop()
	if err != nil {
		log.Error("plugin ended", "error", err)
		os.Exit(1)
	}
}

// run registers p with the host on socket and serves it until the host stops
// it, which is the only end that is not an error.
func run(ctx context.Context, p Plugin, socket string, log *slog.Logger) (err error) {
	if socket == "" {
		return fmt.Errorf("plugin: %s is not set: a plugin is started by its host", SocketEnv)
	}
	document := p.Manifest()
	m, err := manifest.Parse(document)
	if err != nil {
		return err
	}
	if !slices.Contains(m.Kinds, manifest.KindSandboxed) {
		return fmt.Errorf("plugin: %s does not run as its own executable: its manifest has no kind %q", m.ID, manifest.KindSandboxed)
	}
	contract, err := manifest.ParseRange(m.Contract)
	if err != nil {
		return err
	}

	// The dialer knows the path, so no character in it can be read as part of
	// a target.
	conn, err := grpc.NewClient("passthrough:///plugin-host",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithAuthority("localhost"),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socket)
		}))
	if err != nil {
		return fmt.Errorf("plugin: connect to the host: %w", err)
	}
	defer func() { err = errors.Join(err, conn.Close()) }()

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	log = log.With("plugin", m.ID)
	reg := newRegistration(m, conn, log, cancel)
	if err := p.Register(reg); err != nil {
		return fmt.Errorf("plugin: register %s: %w", m.ID, err)
	}
	if err := reg.close(); err != nil {
		return err
	}
	return newSession(reg, conn, cancel).run(ctx, document, contract)
}
