// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package runmodes

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	grpctransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
)

// DaemonConfig starts one qrdbd binary in one run mode.
type DaemonConfig struct {
	// Qrdbd is the daemon binary.
	Qrdbd string
	// Mode is ModeStandalone or ModeRaft.
	Mode string
	// Dir is the work directory of this node (certificates, config, data).
	Dir string
	// SQL provisions a tenant SQL database on the MySQL wire.
	SQL bool
	// StrictSeparation runs the node under auth.separation_of_duties, the
	// RBAC posture a FIPS 140-only node always forces: the bootstrap
	// admin's Owner grant is inert, so it may not serve as the data
	// principal. A default build reaches the FIPS path's authorization
	// with it.
	StrictSeparation bool
	// Log receives the daemon's output; nil discards it.
	Log io.Writer
}

// sqlTenant is the tenant the SQL workloads run in.
const sqlTenant = "runmodes"

// benchPrincipal names the certificate-only user the startup probe and the KV
// and vector workloads run as, in its own tenant benchTenant, holding the
// built-in operator role (the data-plane role). On a FIPS 140-only node the
// bootstrap admin is not a data principal (strict separation of duties makes
// its Owner grant inert, and only the SO may create a role) and the system
// tenant holds no vector namespace (strict tenant isolation), so the harness
// creates this tenant and user on first boot, the same in every posture.
const (
	benchPrincipal   = "runmodes-bench"
	benchTenant      = "runmodes-bench"
	benchTenantAdmin = "runmodes-bench-admin"
)

// benchIdentity names the bench tenant, its first admin and the bench user;
// StartDaemon sets it to benchTenant, benchTenantAdmin and benchPrincipal.
type benchIdentity struct {
	tenant, admin, user string
}

// sqlUser is the SQL tenant's first admin, who runs the SQL workloads.
const sqlUser = "runmodes"

// sqlDatabase is the SQL tenant's database the SQL workloads use.
const sqlDatabase = "runmodes"

// errNotStarted reports a step that needs the daemon's admin client before
// the daemon has one.
var errNotStarted = errors.New("daemon not started")

// ConfigYAML is the configuration file both modes start with: the same
// pebble default database. The KV writes use the client's default write
// option, Sync, in both modes.
const ConfigYAML = "databases:\n  - name: \"default\"\n    backend: \"pebble\"\n"

// strictSeparationYAML is appended to ConfigYAML under
// DaemonConfig.StrictSeparation.
const strictSeparationYAML = "auth:\n  separation_of_duties: true\n"

// Daemon is a qrdbd process of one run mode; it implements Target.
type Daemon struct {
	cfg     DaemonConfig
	args    []string
	dataDir string
	grpc    string
	admin   int
	mysql   int
	ca      *qrdbdharness.CA
	adminKP *qrdbdharness.KeyPair
	// benchAdminKP and benchKP are benchTenant's first admin's and
	// benchPrincipal's certificates, under the tenant CA.
	benchAdminKP *qrdbdharness.KeyPair
	benchKP      *qrdbdharness.KeyPair
	bench        benchIdentity
	userKP       *qrdbdharness.KeyPair
	// tenantCA is the SQL tenant's trust anchor; it issued userKP.
	tenantCA *qrdbdharness.CA
	// initialized is set once the first boot's ceremony has run; a
	// restart on the same data dir boots straight to the unsealed server.
	initialized bool
	// benchCreated is set once the admin has created benchPrincipal; a
	// restart finds it in the data dir.
	benchCreated bool

	mu   sync.RWMutex
	proc *qrdbdharness.Daemon
	// adminClient is the bootstrap admin's, for provisioning; client is
	// benchPrincipal's, for the workloads.
	adminClient *sdk.Client
	client      *sdk.Client
	db          *sql.DB
	// Startup is the first boot: from process start on the empty data dir,
	// through the first-boot init, to the first answered read. It excludes
	// BenchSetup, the harness's own provisioning in that span.
	Startup time.Duration
	// BenchSetup is the time the first boot spent creating the bench tenant
	// and its operator (createBenchPrincipal), timed apart from Startup.
	BenchSetup time.Duration
}

var _ Target = (*Daemon)(nil)

// StartDaemon starts qrdbd in cfg.Mode and waits for the first answered
// KV read, recording the startup time.
func StartDaemon(ctx context.Context, cfg DaemonConfig) (*Daemon, error) {
	if cfg.Mode != ModeStandalone && cfg.Mode != ModeRaft {
		return nil, &Error{Step: "mode", Err: fmt.Errorf("unknown mode %q", cfg.Mode)}
	}
	if cfg.Log == nil {
		cfg.Log = io.Discard
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, &Error{Step: "work dir", Err: err}
	}
	d := &Daemon{cfg: cfg, dataDir: filepath.Join(cfg.Dir, "data")}
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return nil, &Error{Step: "data dir", Err: err}
	}
	cfgPath := filepath.Join(cfg.Dir, "qrdbd.yaml")
	cfgYAML := ConfigYAML
	if cfg.StrictSeparation {
		cfgYAML += strictSeparationYAML
	}
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		return nil, &Error{Step: "config", Err: err}
	}
	ca, err := qrdbdharness.NewCA(cfg.Dir)
	if err != nil {
		return nil, &Error{Step: "CA", Err: err}
	}
	d.ca = ca
	nodeCert, err := ca.Issue(cfg.Dir, qrdbdharness.WithSubject("qrdb-runmodes-node", "system"), qrdbdharness.WithServerAuth())
	if err != nil {
		return nil, &Error{Step: "node certificate", Err: err}
	}
	if d.adminKP, err = ca.Issue(cfg.Dir, qrdbdharness.WithSubject("admin", "system")); err != nil {
		return nil, &Error{Step: "admin certificate", Err: err}
	}
	// The SQL tenant's first admin brings its own certificate, under a CA
	// of its own registered as the tenant's trust anchor (CreateTenant's
	// AdminCertPEM and TrustAnchorsPEM), as the integration harness does.
	tenantDir := filepath.Join(cfg.Dir, "tenant-ca")
	if err := os.MkdirAll(tenantDir, 0o700); err != nil {
		return nil, &Error{Step: "tenant CA dir", Err: err}
	}
	if d.tenantCA, err = qrdbdharness.NewCA(tenantDir); err != nil {
		return nil, &Error{Step: "tenant CA", Err: err}
	}
	if d.userKP, err = d.tenantCA.Issue(tenantDir, qrdbdharness.WithSubject(sqlUser, sqlTenant)); err != nil {
		return nil, &Error{Step: "user certificate", Err: err}
	}
	d.bench = benchIdentity{tenant: benchTenant, admin: benchTenantAdmin, user: benchPrincipal}
	if d.benchAdminKP, err = d.tenantCA.Issue(tenantDir, qrdbdharness.WithSubject(d.bench.admin, d.bench.tenant)); err != nil {
		return nil, &Error{Step: "bench admin certificate", Err: err}
	}
	if d.benchKP, err = d.tenantCA.Issue(tenantDir, qrdbdharness.WithSubject(d.bench.user, d.bench.tenant)); err != nil {
		return nil, &Error{Step: "bench certificate", Err: err}
	}
	raftPort, err := qrdbdharness.ReserveUDPPort()
	if err != nil {
		return nil, &Error{Step: "raft port", Err: err}
	}
	ports, err := qrdbdharness.ReserveTCPPorts(3)
	if err != nil {
		return nil, &Error{Step: "tcp ports", Err: err}
	}
	d.admin, d.mysql = ports[0], ports[2]
	d.grpc = net.JoinHostPort("127.0.0.1", strconv.Itoa(ports[1]))
	raftAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(raftPort))
	// The same flags in both modes, but --mode and the raft-only flags.
	d.args = []string{"start", "--mode", cfg.Mode, "--config", cfgPath,
		"--listen", raftAddr, "--raft-address", raftAddr,
		"--data-dir", d.dataDir, "--sm", "mvcc",
		"--admin-port", strconv.Itoa(ports[0]),
		"--enable-grpc", "--grpc-port", strconv.Itoa(ports[1]),
		"--enable-mysql", "--mysql-port", strconv.Itoa(ports[2]),
		"--sql-database", "qrdb",
	}
	if cfg.Mode == ModeRaft {
		d.args = append(d.args, "--discovery", "static",
			"--peers", "1="+raftAddr, "--shard-id", "1", "--replica-id", "1")
	}
	d.args = append(d.args, ca.TLSFlags(nodeCert)...)

	start := time.Now()
	if err := d.launch(ctx); err != nil {
		return nil, err
	}
	if err := WaitFirstGet(ctx, d.KV, "bench/startup-probe", true); err != nil {
		_ = d.Stop()
		return nil, err
	}
	// The bench principal's creation is harness provisioning, not boot:
	// launch times it into BenchSetup, and it is taken out of the span.
	d.Startup = time.Since(start) - d.BenchSetup
	if cfg.SQL {
		if err := d.provisionSQL(ctx); err != nil {
			_ = d.Stop()
			return nil, err
		}
	}
	return d, nil
}

// launch starts the process, waits for health (and the leader in raft
// mode) and connects the gRPC client.
func (d *Daemon) launch(ctx context.Context) error {
	proc, err := qrdbdharness.Start(d.cfg.Qrdbd, d.args, qrdbdharness.WithOutput(d.cfg.Log))
	if err != nil {
		return &Error{Step: "start qrdbd " + d.cfg.Mode, Err: err}
	}
	d.mu.Lock()
	d.proc = proc
	d.mu.Unlock()
	timeout := 90 * time.Second
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
	}
	base := "https://127.0.0.1:" + strconv.Itoa(d.admin)
	if !d.initialized {
		if err := d.initBarrier(ctx, base); err != nil {
			_ = proc.Stop()
			return err
		}
		d.initialized = true
	}
	if err := qrdbdharness.WaitForHTTPOK(base+"/health", d.ca.Pool, nil, timeout); err != nil {
		_ = proc.Stop()
		return &Error{Step: "health", Err: err}
	}
	if d.cfg.Mode == ModeRaft {
		adminTLS, err := d.adminKP.TLSCertificate()
		if err != nil {
			_ = proc.Stop()
			return &Error{Step: "admin TLS", Err: err}
		}
		if err := qrdbdharness.WaitForLeader(base+"/status", d.ca.Pool, &adminTLS, timeout); err != nil {
			_ = proc.Stop()
			return &Error{Step: "leader", Err: err}
		}
	}
	admin, err := d.dial(ctx, d.adminKP)
	if err != nil {
		_ = proc.Stop()
		return err
	}
	if !d.benchCreated {
		setup := time.Now()
		if err := d.createBenchPrincipal(ctx, admin); err != nil {
			_ = admin.Close()
			_ = proc.Stop()
			return err
		}
		d.BenchSetup = time.Since(setup)
		d.benchCreated = true
	}
	client, err := d.dial(ctx, d.benchKP)
	if err != nil {
		_ = admin.Close()
		_ = proc.Stop()
		return err
	}
	d.mu.Lock()
	d.adminClient, d.client = admin, client
	d.mu.Unlock()
	return nil
}

// createBenchPrincipal creates, as the bootstrap admin, the bench tenant
// d.bench.tenant (its first admin benchAdminKP, its trust anchor the tenant
// CA), and, as that tenant admin, the certificate-only user benchKP
// authenticates as (CN d.bench.user, O d.bench.tenant), holding the tenant's built-in operator role
// by its canonical id, with benchKP's certificate binding enrolled.
func (d *Daemon) createBenchPrincipal(ctx context.Context, admin *sdk.Client) error {
	if _, err := admin.Tenants().CreateTenant(ctx, &transport.CreateTenantRequest{
		ID:              d.bench.tenant,
		Name:            d.bench.tenant,
		AdminUsername:   d.bench.admin,
		AdminCertPEM:    string(d.benchAdminKP.CertPEM),
		TrustAnchorsPEM: string(d.tenantCA.CertPEM),
	}); err != nil {
		return &Error{Step: "bench tenant create", Err: err}
	}
	tenantAdmin, err := d.dial(ctx, d.benchAdminKP)
	if err != nil {
		return err
	}
	defer func() { _ = tenantAdmin.Close() }()
	operator := role.SystemRoleID(d.bench.tenant, role.RoleNameOperator)
	u, err := tenantAdmin.Users().CreateUser(ctx, &transport.CreateUserRequest{
		Username: d.bench.user, TenantID: d.bench.tenant, RoleIDs: []string{operator}, WithoutEmailLoginKey: true,
	})
	if err != nil {
		return &Error{Step: "bench user create", Err: err}
	}
	if u == nil || u.ID == 0 {
		return &Error{Step: "bench user create", Err: errors.New("no user id in the reply")}
	}
	// A FIPS 140-only node requires an enrolled binding for every
	// certificate (auth.mtls_binding_policy "required"); no expiry.
	thumb, err := user.ComputeSPKIThumbprintFromCertPEM(d.benchKP.CertPEM)
	if err != nil {
		return &Error{Step: "bench certificate thumbprint", Err: err}
	}
	if _, err := tenantAdmin.Users().AddCertBinding(ctx, u.ID, thumb, 0); err != nil {
		return &Error{Step: "bench certificate binding", Err: err}
	}
	return nil
}

// Fixed PINs of the benchmark's throwaway nodes: a fresh data dir per run,
// deleted with the work dir, holding only benchmark keys.
const (
	benchSOPIN   = "runmodes-bench-so-pin"
	benchUserPIN = "runmodes-bench-user-pin"
)

// initBarrier runs the first-boot ceremony (qrdb init) on the sealed-window
// listener, as the integration harness does (initAndUnsealBarrierCeremony):
// fixed test PINs, the admin certificate as the bootstrap admin, an empty
// passphrase. Both modes take the same step. It is settled by a 2xx, an
// "already" reply, or /health answering OK (a reply lost to the sealed
// listener closing under it).
func (d *Daemon) initBarrier(ctx context.Context, base string) error {
	adminPEM, err := os.ReadFile(d.adminKP.CertPath)
	if err != nil {
		return &Error{Step: "init: admin certificate", Err: err}
	}
	body, err := json.Marshal(map[string]any{
		"so_pin":         benchSOPIN,
		"user_pin":       benchUserPIN,
		"admin_cert_pem": string(adminPEM),
		"secret":         []byte{},
	})
	if err != nil {
		return &Error{Step: "init: request", Err: err}
	}
	adminTLS, err := d.adminKP.TLSCertificate()
	if err != nil {
		return &Error{Step: "init: admin TLS", Err: err}
	}
	clientTLS, err := tlsconfig.Client(tlsconfig.ClientOptions{RootCAs: d.ca.Pool, Certificate: &adminTLS})
	if err != nil {
		return &Error{Step: "init: client TLS", Err: err}
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: clientTLS}}
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var lastErr error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/ceremony/initialize", bytes.NewReader(body))
		if err != nil {
			return &Error{Step: "init: request", Err: err}
		}
		req.Header.Set("Content-Type", "application/json")
		if resp, err := client.Do(req); err == nil {
			reply, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode < 300 || bytes.Contains(reply, []byte("already")) {
				return nil
			}
			lastErr = fmt.Errorf("status %d: %s", resp.StatusCode, bytes.TrimSpace(reply))
		} else {
			lastErr = err
		}
		if healthOK(ctx, client, base) {
			return nil
		}
		select {
		case <-ctx.Done():
			return &Error{Step: "init", Err: fmt.Errorf("%w (last: %w)", ctx.Err(), lastErr)}
		case <-tick.C:
		}
	}
}

func healthOK(ctx context.Context, client *http.Client, base string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (d *Daemon) provisionSQL(ctx context.Context) error {
	if err := d.createSQLTenant(ctx); err != nil {
		return err
	}
	user, err := d.dial(ctx, d.userKP)
	if err != nil {
		return err
	}
	defer func() { _ = user.Close() }()
	if err := createSQLDatabase(ctx, user.Database()); err != nil {
		return err
	}
	if err := enableMySQL(ctx, user.Database()); err != nil {
		return err
	}
	return d.openSQL(ctx)
}

// createSQLTenant creates the SQL tenant as the system admin, with userKP's
// certificate as its first admin and tenantCA as its trust anchor.
func (d *Daemon) createSQLTenant(ctx context.Context) error {
	d.mu.RLock()
	admin := d.adminClient
	d.mu.RUnlock()
	if admin == nil {
		return &Error{Step: "tenant create", Err: errNotStarted}
	}
	if _, err := admin.Tenants().CreateTenant(ctx, &transport.CreateTenantRequest{
		ID:              sqlTenant,
		Name:            sqlTenant,
		AdminUsername:   sqlUser,
		AdminCertPEM:    string(d.userKP.CertPEM),
		TrustAnchorsPEM: string(d.tenantCA.CertPEM),
	}); err != nil {
		return &Error{Step: "tenant create", Err: err}
	}
	return nil
}

// createSQLDatabase creates the benchmark's pebble database in the caller's
// tenant.
func createSQLDatabase(ctx context.Context, db transport.DatabaseClient) error {
	if _, err := db.CreateDatabase(ctx, transport.CreateDatabaseRequest{Name: sqlDatabase, Backend: "pebble"}); err != nil {
		return &Error{Step: "database create", Err: err}
	}
	return nil
}

// enableMySQL serves the benchmark's database on the MySQL wire.
func enableMySQL(ctx context.Context, db transport.DatabaseClient) error {
	if _, err := db.UpdateDatabaseProtocol(ctx, transport.UpdateDatabaseProtocolRequest{Name: sqlDatabase, MySQL: true}); err != nil {
		return &Error{Step: "database update-protocol", Err: err}
	}
	return nil
}

// openSQL opens the daemon's MySQL pool as the SQL tenant's admin and pings
// it; the pool is kept only when the ping answers.
func (d *Daemon) openSQL(ctx context.Context) error {
	userTLS, err := d.userKP.TLSCertificate()
	if err != nil {
		return &Error{Step: "user TLS", Err: err}
	}
	clientTLS, err := tlsconfig.Client(tlsconfig.ClientOptions{RootCAs: d.ca.Pool, Certificate: &userTLS})
	if err != nil {
		return &Error{Step: "mysql client TLS", Err: err}
	}
	tlsName := "runmodes-" + d.cfg.Mode
	if err := gomysql.RegisterTLSConfig(tlsName, clientTLS); err != nil {
		return &Error{Step: "mysql TLS", Err: err}
	}
	db, err := sql.Open("mysql", fmt.Sprintf("%s@tcp(127.0.0.1:%d)/%s?tls=%s", sqlUser, d.mysql, sqlDatabase, tlsName))
	if err != nil {
		return &Error{Step: "open sql", Err: err}
	}
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(64)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return &Error{Step: "ping sql", Err: err}
	}
	d.mu.Lock()
	d.db = db
	d.mu.Unlock()
	return nil
}

// dial connects an SDK client to the daemon's gRPC port as kp.
func (d *Daemon) dial(ctx context.Context, kp *qrdbdharness.KeyPair) (*sdk.Client, error) {
	tr, err := grpctransport.New(transport.WithAddress(d.grpc),
		transport.WithMTLS(kp.CertPath, kp.KeyPath, d.ca.CertPath))
	if err != nil {
		return nil, &Error{Step: "grpc transport", Err: err}
	}
	client, err := sdk.NewClient(tr)
	if err != nil {
		return nil, &Error{Step: "grpc client", Err: err}
	}
	if err := client.Connect(ctx); err != nil {
		_ = client.Close()
		return nil, &Error{Step: "grpc connect", Err: err}
	}
	return client, nil
}

// Mode implements Target.
func (d *Daemon) Mode() string { return d.cfg.Mode }

// Address implements Target: the gRPC address.
func (d *Daemon) Address() string { return d.grpc }

// DataDir implements Target.
func (d *Daemon) DataDir() string { return d.dataDir }

// PID implements Target.
func (d *Daemon) PID() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.proc == nil || d.proc.Cmd().Process == nil {
		return 0
	}
	return d.proc.Cmd().Process.Pid
}

// KV implements Target.
func (d *Daemon) KV() transport.KVClient {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.client == nil {
		return nil
	}
	return d.client.KV()
}

// Vector implements Target.
func (d *Daemon) Vector() transport.VectorClient {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.client == nil {
		return nil
	}
	return d.client.Vector()
}

// SQL implements Target.
func (d *Daemon) SQL() *sql.DB {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.db
}

func (d *Daemon) closeClients() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.client != nil {
		_ = d.client.Close()
		d.client = nil
	}
	if d.adminClient != nil {
		_ = d.adminClient.Close()
		d.adminClient = nil
	}
}

// Stop implements Target.
func (d *Daemon) Stop() error {
	d.closeClients()
	d.mu.Lock()
	db := d.db
	d.db = nil
	proc := d.proc
	d.mu.Unlock()
	if db != nil {
		_ = db.Close()
	}
	if proc == nil {
		return nil
	}
	return proc.Stop()
}

// Kill implements Target.
func (d *Daemon) Kill() error {
	d.closeClients()
	d.mu.RLock()
	proc := d.proc
	d.mu.RUnlock()
	if proc == nil {
		return nil
	}
	return proc.Kill()
}

// Restart implements Target: the same arguments on the same data dir, with
// new gRPC clients. The SQL pool is not reopened: Stop closed it (SQL then
// returns nil), while after Kill the pool is kept and dials the restarted
// daemon on its next use.
func (d *Daemon) Restart(ctx context.Context) error {
	return d.launch(ctx)
}
