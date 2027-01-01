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

// Package certreload serves a certificate from files that are replaced while
// it is in use. A handshake presents the certificate that is current when it
// starts; a connection that is already open is left alone.
//
// The daemon's listeners and an embedder's QUIC link use the same Reloader:
// its GetCertificate and GetClientCertificate go into the options of
// package tlsconfig.
//
// Embedders import it as github.com/jeremyhahn/go-qrdb/sdk/go/certreload.
package certreload

import (
	"crypto/tls"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
)

// debounceInterval is the duration the file watcher waits after the last
// filesystem event before triggering a certificate reload. This prevents
// redundant reloads when a file is written in multiple steps (e.g.,
// truncate + write).
const debounceInterval = 100 * time.Millisecond

// Reloader holds the current certificate of a pair of files. It watches the
// directories of both files and loads the pair again when one of them is
// written or created. The certificate is in an atomic pointer, so concurrent
// TLS handshakes always see a consistent one without locking. A Reloader is
// safe for concurrent use.
type Reloader struct {
	certPath string
	keyPath  string
	cert     atomic.Pointer[tls.Certificate]
	watcher  *fsnotify.Watcher
	logger   *slog.Logger
	done     chan struct{}
	stop     sync.Once
}

// New loads the certificate of certPath and keyPath and starts to watch the
// directories they are in. Changes that follow each other closely make one
// reload. A nil logger means slog.Default. The caller must call Stop to
// release the watcher.
func New(certPath, keyPath string, logger *slog.Logger) (*Reloader, error) {
	if logger == nil {
		logger = slog.Default()
	}
	absCert, err := filepath.Abs(certPath)
	if err != nil {
		return nil, &Error{Path: certPath, Err: err}
	}
	absKey, err := filepath.Abs(keyPath)
	if err != nil {
		return nil, &Error{Path: keyPath, Err: err}
	}

	cert, err := tls.LoadX509KeyPair(absCert, absKey)
	if err != nil {
		return nil, &Error{Path: absCert, Err: err}
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, &Error{Path: absCert, Err: err}
	}

	// Watch the parent directory so we catch file renames, creates,
	// and writes that tools like kubectl or certbot may perform.
	certDir := filepath.Dir(absCert)
	keyDir := filepath.Dir(absKey)

	if err := watcher.Add(certDir); err != nil {
		_ = watcher.Close()
		return nil, &Error{Path: certDir, Err: err}
	}
	if keyDir != certDir {
		if err := watcher.Add(keyDir); err != nil {
			_ = watcher.Close()
			return nil, &Error{Path: keyDir, Err: err}
		}
	}

	r := &Reloader{
		certPath: absCert,
		keyPath:  absKey,
		watcher:  watcher,
		logger:   logger,
		done:     make(chan struct{}),
	}
	r.cert.Store(&cert)

	go r.watch()

	logger.Info("certificate reloader started",
		"cert", absCert,
		"key", absKey,
		"watch_dir", certDir,
	)

	return r, nil
}

// GetCertificate returns the current certificate for the server side of a
// handshake. It satisfies the tls.Config.GetCertificate callback signature.
func (r *Reloader) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.cert.Load(), nil
}

// GetClientCertificate returns the same certificate for the client side of a
// handshake, so a connection its holder dials presents the leaf its listeners
// serve. It satisfies the tls.Config.GetClientCertificate callback signature.
func (r *Reloader) GetClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return r.cert.Load(), nil
}

// Reload loads the certificate and key from disk and atomically swaps
// the stored pointer. On success the new certificate is immediately
// visible to all TLS handshakes. On failure the previous certificate
// remains active and an *Error is returned.
func (r *Reloader) Reload() error {
	cert, err := tls.LoadX509KeyPair(r.certPath, r.keyPath)
	if err != nil {
		r.logger.Error("certificate reload failed, keeping previous certificate",
			"cert", r.certPath,
			"key", r.keyPath,
			"error", err,
		)
		return &Error{Path: r.certPath, Err: err}
	}

	r.cert.Store(&cert)

	r.logger.Info("certificate reloaded successfully",
		"cert", r.certPath,
		"key", r.keyPath,
	)
	return nil
}

// Stop shuts down the filesystem watcher and signals the watch
// goroutine to exit. The last loaded certificate is still served. Subsequent
// calls are no-ops.
func (r *Reloader) Stop() error {
	var err error
	r.stop.Do(func() {
		close(r.done)
		err = r.watcher.Close()
	})
	return err
}

// watch runs in a dedicated goroutine and listens for filesystem events.
// It uses a debounce timer to coalesce rapid writes into a single
// Reload call. Only events matching the certificate or key file paths
// trigger a reload.
func (r *Reloader) watch() {
	certBase := filepath.Base(r.certPath)
	keyBase := filepath.Base(r.keyPath)

	var debounce *time.Timer

	for {
		select {
		case <-r.done:
			if debounce != nil {
				debounce.Stop()
			}
			return

		case event, ok := <-r.watcher.Events:
			if !ok {
				return
			}

			// Only react to writes and creates on the cert or key files.
			if event.Op&(fsnotify.Write|fsnotify.Create) == 0 {
				continue
			}

			base := filepath.Base(event.Name)
			if base != certBase && base != keyBase {
				continue
			}

			// Reset the debounce timer. If it fires, Reload is called.
			if debounce != nil {
				debounce.Stop()
			}
			debounce = time.AfterFunc(debounceInterval, func() {
				if err := r.Reload(); err != nil {
					r.logger.Error("debounced reload failed", "error", err)
				}
			})

		case err, ok := <-r.watcher.Errors:
			if !ok {
				return
			}
			r.logger.Error("filesystem watcher error", "error", err)
		}
	}
}
