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

//go:build desktop

package main

import (
	"context"

	"github.com/wailsapp/wails/v2"
	"github.com/wailsapp/wails/v2/pkg/options"
	"github.com/wailsapp/wails/v2/pkg/options/assetserver"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// launchGUI creates all Wails bindings and launches the desktop
// application window. It blocks until the user closes the window.
// The logFile parameter is the path from --log-file (empty when
// logging to stdout). Without a front end built in (the qrdb_console tag,
// gui_assets.go) it returns errConsoleNotBuilt before opening a window.
func launchGUI(log *sdk.ConcreteLogger, logFile string) error {
	if guiAssets == nil {
		return errConsoleNotBuilt
	}

	log.Debug("creating Wails bindings")

	b := createGUIBindings(log, logFile)

	log.Debug("launching Wails application")

	return wails.Run(&options.App{
		Title:  "QRDB",
		Width:  1400,
		Height: 900,
		AssetServer: &assetserver.Options{
			Assets: guiAssets,
		},
		OnStartup: func(ctx context.Context) {
			log.Debug("Wails OnStartup")
			b.conn.startup(ctx)
			b.connManager.startup(ctx)
			b.server.startup(ctx)
			b.daemon.startup(ctx)
		},
		OnDomReady: func(_ context.Context) {
			log.Debug("Wails OnDomReady")
		},
		OnShutdown: func(ctx context.Context) {
			log.Debug("Wails OnShutdown")
			b.daemon.shutdown(ctx)
			b.connManager.shutdown(ctx)
			b.server.shutdown(ctx)
			b.conn.shutdown(ctx)
		},
		Bind: b.bindList(),
	})
}
