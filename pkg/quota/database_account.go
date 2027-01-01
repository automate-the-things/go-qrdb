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

package quota

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
)

// DatabaseAccount is the name of a database's account: its name and its
// incarnation, so a database created again under a dropped one's name starts
// with an account of its own.
func DatabaseAccount(name, incarnation string) string {
	return name + "\x00" + incarnation
}

// databaseAccountKey names one database's account.
type databaseAccountKey struct {
	tenantID string
	database string
}

// databaseCounter is the account of one database on this process. Its size is
// base plus what was admitted here and base does not hold yet.
type databaseCounter struct {
	mu sync.Mutex
	// base is the durable size as last read, committed or measured.
	base int64
	// admitted is the running sum of the bytes admitted less the bytes
	// freed; settled is the part of it base holds.
	admitted int64
	settled  int64
	// loaded reports that base was read, committed or measured.
	loaded bool
	// replace makes the next flush write the size over the durable one
	// instead of adding to it.
	replace bool
}

// sizeLocked returns the database's size, floored at zero. The caller must
// hold c.mu.
func (c *databaseCounter) sizeLocked() int64 {
	return max(c.base+c.admitted-c.settled, 0)
}

// settleLocked sets the size as of mark, a value admitted had. The caller must
// hold c.mu.
func (c *databaseCounter) settleLocked(base, mark int64) {
	c.base = base
	c.settled = mark
	c.loaded = true
}

// databaseAccounts holds the accounts of the databases whose size is limited.
type databaseAccounts struct {
	sizes  DatabaseSizesFunc
	flush  DatabaseSizesFlushFunc
	list   DatabaseListFunc
	logger *slog.Logger

	// mu guards counters, and is never held while a counter is locked.
	mu       sync.RWMutex
	counters map[databaseAccountKey]*databaseCounter

	// flushMu makes one flush, one measured size or one drop change the
	// bases at a time.
	flushMu sync.Mutex
}

// durable reports whether the accounts have a durable size behind them.
func (d *databaseAccounts) durable() bool {
	return d.sizes != nil && d.flush != nil
}

// counter returns the counter of one database, creating it on first use.
func (d *databaseAccounts) counter(key databaseAccountKey) *databaseCounter {
	d.mu.RLock()
	c, ok := d.counters[key]
	d.mu.RUnlock()
	if ok {
		return c
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if c, ok = d.counters[key]; ok {
		return c
	}
	if d.counters == nil {
		d.counters = make(map[databaseAccountKey]*databaseCounter)
	}
	c = &databaseCounter{}
	d.counters[key] = c
	return c
}

// held returns the counters of tenantID's databases by account.
func (d *databaseAccounts) held(tenantID string) map[string]*databaseCounter {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make(map[string]*databaseCounter)
	for key, c := range d.counters {
		if key.tenantID == tenantID {
			out[key.database] = c
		}
	}
	return out
}

// remove forgets the counter of one database.
func (d *databaseAccounts) remove(key databaseAccountKey) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.counters, key)
}

// loadLocked reads the durable size of key into c. Like a tenant's, a size that
// cannot be read never blocks a write: it counts as zero, and the next use
// reads it again. The caller must hold c.mu.
func (d *databaseAccounts) loadLocked(ctx context.Context, key databaseAccountKey, c *databaseCounter) {
	if c.loaded || !d.durable() {
		return
	}
	sizes, err := d.sizes(ctx, key.tenantID)
	if err != nil {
		d.logger.Warn("quota accountant: database size load failed",
			slog.String("tenant_id", key.tenantID), slog.Any("error", err))
		return
	}
	c.base = sizes[key.database]
	c.loaded = true
}

// flushAll persists the accounts of every tenant's databases.
func (d *databaseAccounts) flushAll(ctx context.Context) {
	if !d.durable() {
		return
	}
	tenants := make(map[string]struct{})
	d.mu.RLock()
	for key := range d.counters {
		tenants[key.tenantID] = struct{}{}
	}
	d.mu.RUnlock()
	for tenantID := range tenants {
		if err := d.flushTenant(ctx, tenantID); err != nil {
			d.logger.Warn("quota accountant: database size flush failed",
				slog.String("tenant_id", tenantID), slog.Any("error", err))
		}
	}
}

// flushTenant adds what was admitted here to the durable sizes of tenantID's
// databases, in one write, and takes the sizes it reads back as the new bases,
// so the bytes other members flushed are counted here from then on. An error
// changes no account: what was admitted stays for the next flush.
func (d *databaseAccounts) flushTenant(ctx context.Context, tenantID string) error {
	d.flushMu.Lock()
	defer d.flushMu.Unlock()

	// The accounts are collected before the databases are listed, so a
	// database created in between is not taken for a dropped one.
	held := d.held(tenantID)
	dropped := d.dropped(ctx, tenantID, held)

	sizes, err := d.sizes(ctx, tenantID)
	if err != nil {
		return err
	}
	changes := make(map[string]DatabaseSizeChange)
	marks := make(map[string]int64, len(held))
	for database, c := range held {
		if dropped[database] {
			if _, ok := sizes[database]; ok {
				changes[database] = DatabaseSizeChange{Replace: true}
			}
			continue
		}
		c.mu.Lock()
		marks[database] = c.admitted
		delta, size, replace := c.admitted-c.settled, c.sizeLocked(), c.replace
		c.mu.Unlock()
		switch {
		case replace && size != sizes[database]:
			changes[database] = DatabaseSizeChange{Bytes: size, Replace: true}
		case !replace && delta != 0:
			changes[database] = DatabaseSizeChange{Bytes: delta}
		}
	}
	if len(changes) > 0 {
		if sizes, err = d.flush(ctx, tenantID, changes); err != nil {
			return err
		}
	}
	for database, c := range held {
		if dropped[database] {
			d.remove(databaseAccountKey{tenantID: tenantID, database: database})
			continue
		}
		c.mu.Lock()
		c.settleLocked(sizes[database], marks[database])
		c.replace = false
		c.mu.Unlock()
	}
	return nil
}

// dropped returns the accounts of held whose database the tenant no longer has.
// An account without an incarnation is never among them, and none is when the
// databases cannot be listed.
func (d *databaseAccounts) dropped(ctx context.Context, tenantID string, held map[string]*databaseCounter) map[string]bool {
	if d.list == nil || len(held) == 0 {
		return nil
	}
	listed, err := d.list(ctx, tenantID)
	if err != nil {
		d.logger.Warn("quota accountant: database listing failed",
			slog.String("tenant_id", tenantID), slog.Any("error", err))
		return nil
	}
	out := make(map[string]bool)
	for database := range held {
		if !strings.HasSuffix(database, "\x00") && !slices.Contains(listed, database) {
			out[database] = true
		}
	}
	return out
}

// ReserveDatabase admits n bytes against the account of one database, as
// Reserve does against its tenant's. A limit of 0 refuses the first byte and -1
// is unlimited. n <= 0 is a no-op. It returns *ExceededError for
// ResourceDatabaseSizeBytes when the database would grow past limit, and then
// reserves nothing. The tenant's account is not touched.
func (a *Accountant) ReserveDatabase(ctx context.Context, tenantID, database string, limit, n int64) error {
	if n <= 0 {
		return nil
	}
	key := databaseAccountKey{tenantID: tenantID, database: database}
	c := a.databases.counter(key)
	c.mu.Lock()
	defer c.mu.Unlock()
	a.databases.loadLocked(ctx, key, c)
	cur := c.sizeLocked()
	if limit != unlimited && cur+n > limit {
		return &ExceededError{
			TenantID: tenantID,
			Resource: ResourceDatabaseSizeBytes,
			Current:  cur,
			Limit:    limit,
		}
	}
	c.admitted += n
	return nil
}

// ReleaseDatabase takes n bytes off the account of one database: a reservation
// whose write failed, or bytes a delete freed. n <= 0 is a no-op.
func (a *Accountant) ReleaseDatabase(tenantID, database string, n int64) {
	if n <= 0 {
		return
	}
	c := a.databases.counter(databaseAccountKey{tenantID: tenantID, database: database})
	c.mu.Lock()
	c.admitted -= n
	c.mu.Unlock()
}

// MeasureDatabase sets the account of one database to the size measure
// returns, and the next flush writes that size over the durable one. Bytes
// admitted or freed while measure runs stay counted on top of it. An error of
// measure is returned and leaves the account as it was.
func (a *Accountant) MeasureDatabase(tenantID, database string, measure func() (int64, error)) error {
	c := a.databases.counter(databaseAccountKey{tenantID: tenantID, database: database})
	c.mu.Lock()
	mark := c.admitted
	c.mu.Unlock()
	size, err := measure()
	if err != nil {
		return err
	}
	a.databases.flushMu.Lock()
	defer a.databases.flushMu.Unlock()
	c.mu.Lock()
	c.settleLocked(size, mark)
	c.replace = true
	c.mu.Unlock()
	return nil
}

// FlushDatabases persists the accounts of one tenant's databases, as Flush does
// for every tenant's.
func (a *Accountant) FlushDatabases(ctx context.Context, tenantID string) error {
	if !a.databases.durable() {
		return nil
	}
	return a.databases.flushTenant(ctx, tenantID)
}

// DropDatabase removes the account of a dropped database and its durable size.
// On an error the account stays with a size of zero, which the next flush
// writes.
func (a *Accountant) DropDatabase(ctx context.Context, tenantID, database string) error {
	d := &a.databases
	d.flushMu.Lock()
	defer d.flushMu.Unlock()
	key := databaseAccountKey{tenantID: tenantID, database: database}
	if d.durable() {
		if err := d.removeSize(ctx, key); err != nil {
			c := d.counter(key)
			c.mu.Lock()
			c.settleLocked(0, c.admitted)
			c.replace = true
			c.mu.Unlock()
			return err
		}
	}
	d.remove(key)
	return nil
}

// removeSize removes the durable size of one database, if it has one.
func (d *databaseAccounts) removeSize(ctx context.Context, key databaseAccountKey) error {
	sizes, err := d.sizes(ctx, key.tenantID)
	if err != nil {
		return err
	}
	if _, ok := sizes[key.database]; !ok {
		return nil
	}
	_, err = d.flush(ctx, key.tenantID, map[string]DatabaseSizeChange{key.database: {Replace: true}})
	return err
}
