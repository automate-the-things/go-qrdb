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

//go:build integration

package integration_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	grpctransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
	mcptransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp"
	quictransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/quic"
	resttransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
	unixtransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/unix"
)

const (
	// spdHolder is the service the nodes accept delegations for, spdMaker a
	// service that makes one, spdLeaver one that is deleted, and spdStays one
	// nobody ends.
	spdHolder = "spd-holder"
	spdMaker  = "spd-maker"
	spdLeaver = "spd-leaver"
	spdStays  = "spd-stays"

	spdMembers  = 3
	spdDatabase = "fwd-anchor"
	spdKey      = "spd/k"

	// spdSettle bounds what the cluster settles on its own before the test:
	// a feature's activation, a replica's election, a trust anchor's arrival.
	// No refusal of an ended service is waited for.
	spdSettle = 120 * time.Second
	// spdCall bounds one call; spdWatchEnd one wait for an idle watch to end.
	spdCall     = 30 * time.Second
	spdWatchEnd = 60 * time.Second
)

// spdDialers is every network transport, dialled at one member.
var spdDialers = map[string]func(n *fwdNode, tlsCfg *tls.Config) (transport.Transport, error){
	"rest": func(n *fwdNode, tlsCfg *tls.Config) (transport.Transport, error) {
		return resttransport.New(transport.WithAddress(fmt.Sprintf("https://127.0.0.1:%d", n.admin)), transport.WithTLSConfig(tlsCfg))
	},
	"grpc": func(n *fwdNode, tlsCfg *tls.Config) (transport.Transport, error) {
		return grpctransport.New(transport.WithAddress(fmt.Sprintf("127.0.0.1:%d", n.grpc)), transport.WithTLSConfig(tlsCfg))
	},
	"quic": func(n *fwdNode, tlsCfg *tls.Config) (transport.Transport, error) {
		return quictransport.New(transport.WithAddress(fmt.Sprintf("127.0.0.1:%d", n.quic)), transport.WithTLSConfig(tlsCfg))
	},
	"mcp": func(n *fwdNode, tlsCfg *tls.Config) (transport.Transport, error) {
		return mcptransport.New(transport.WithAddress(fmt.Sprintf("https://127.0.0.1:%d/mcp", n.mcp)), transport.WithTLSConfig(tlsCfg))
	},
	"unix": func(n *fwdNode, tlsCfg *tls.Config) (transport.Transport, error) {
		return unixtransport.New(transport.WithAddress(n.unix), transport.WithTLSConfig(tlsCfg))
	},
}

// spdSession is one caller's open connection to one member over one
// transport, with a watch when it opened one.
type spdSession struct {
	protocol string
	where    string
	client   *sdk.Client
	watch    <-chan transport.WatchResponse
}

// spdCaller is a caller with an open session on every member over every
// transport.
type spdCaller struct {
	name     string
	cert     tls.Certificate
	sessions []*spdSession
}

type spdCluster struct {
	*fwdCluster
	issuing *qrdbdharness.CA // the tenant's workload authority
	issuer  string
	admin   *sdk.Client // the tenant's administrator, on the first member
}

// startSPDCluster starts three embedded members, one raft tenant, and a policy
// that lets the tenant's services read and watch keys and, for spdMaker,
// delegate.
func startSPDCluster(t *testing.T) *spdCluster {
	t.Helper()
	sdk.RegisterPermissionRoleGrant(spdHolder, permission.KVGet)
	policy := &abac.Policy{
		APIVersion: "abac.qrdb.io/v1",
		Kind:       abac.PolicyKind,
		Metadata:   abac.PolicyMetadata{Name: "spd", Tenant: fwdTenantID},
		Spec: abac.PolicySpec{
			Subjects: abac.SubjectSelector{Services: []string{spdHolder, spdMaker, spdLeaver, spdStays}},
			Rules: []abac.Rule{
				{Name: "read", Effect: abac.EffectAllow, Actions: []string{"get"}, Resources: []string{"kv"}},
				{Name: "watch", Effect: abac.EffectAllow, Actions: []string{"watch"}, Resources: []string{"watch"}},
				{Name: "delegate", Effect: abac.EffectAllow, Actions: []string{"delegate"}, Resources: []string{"certs"}},
			},
		},
	}
	options := func(*testCA) []qrdbnode.NodeOption {
		return []qrdbnode.NodeOption{
			qrdbnode.WithServicePrincipal(spdHolder),
			qrdbnode.WithABACPolicies([]*abac.Policy{policy}),
			qrdbnode.WithDefaultTenantEntitlements(&quota.Entitlements{
				AllowedIsolationModes:     []string{quota.IsolationModePrefix, quota.IsolationModeRaft},
				AllowDedicatedRaft:        true,
				AllowDedicatedWAL:         true,
				AllowSystemManagedBarrier: true,
				AllowedVolumePools:        []string{"default"},
			}),
		}
	}
	c := &spdCluster{fwdCluster: startFwdClusterWith(t, spdMembers, map[int]fwdEmbedded{0: options, 1: options, 2: options}, false)}
	c.waitForFeatures(t, spdSettle, featuregate.ServicePrincipalRecords,
		featuregate.ServicePrincipalCredentials, featuregate.ServicePrincipalDelegations)

	_, kp := seatTenantProvisionerKeyPair(t, c.ca, c.nodes[0].admin, fwdTenantID, c.fwdCluster.admin, false)
	cert, err := kp.TLSCertificate()
	if err != nil {
		t.Fatalf("the administrator's certificate: %v", err)
	}
	if c.admin, err = c.connect(t, 0, "rest", cert); err != nil {
		t.Fatalf("connect the administrator: %v", err)
	}

	if c.issuing, err = qrdbdharness.NewCA(t.TempDir(), qrdbdharness.WithCACommonName("spd-workloads")); err != nil {
		t.Fatalf("the workload authority: %v", err)
	}
	if _, err := c.admin.Tenants().AddTrustAnchors(spdContext(t), &transport.AddTrustAnchorsRequest{
		TenantID: fwdTenantID, CertsPEM: string(c.issuing.CertPEM),
	}); err != nil {
		t.Fatalf("register the workload authority: %v", err)
	}
	block, _ := pem.Decode(c.issuing.CertPEM)
	root, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse the workload authority: %v", err)
	}
	c.issuer = auth.ServiceIssuer(root)
	c.put(t, spdKey)
	return c
}

func spdContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), spdCall)
	t.Cleanup(cancel)
	return ctx
}

// put writes key as the tenant's own writer.
func (c *spdCluster) put(t *testing.T, key string) {
	t.Helper()
	awaitClusterCondition(t, spdSettle, "write of "+key, func() error {
		if a := (restFwdTransport{}).put(t, c.fwdCluster, 0, fwdAsWriter, spdDatabase, key, "v"); !a.ok {
			return fmt.Errorf("put refused: %+v", a)
		}
		return nil
	})
}

// connect opens a connection to member i.
func (c *spdCluster) connect(t *testing.T, i int, protocol string, cert tls.Certificate) (*sdk.Client, error) {
	t.Helper()
	tr, err := spdDialers[protocol](c.nodes[i], &tls.Config{
		Certificates: []tls.Certificate{cert}, RootCAs: c.ca.Pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13,
	})
	if err != nil {
		t.Fatalf("the %s transport: %v", protocol, err)
	}
	client, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("the %s client: %v", protocol, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, client.Connect(spdContext(t))
}

// read reads the tenant's key over client.
func (c *spdCluster) read(t *testing.T, client *sdk.Client) error {
	t.Helper()
	scoped, err := client.DatabaseScoped(spdDatabase)
	if err != nil {
		t.Fatalf("DatabaseScoped: %v", err)
	}
	_, err = scoped.KV().Get(spdContext(t), spdKey)
	return err
}

// login connects to member i and reads: the refusal of a certificate may come
// at the handshake or at the first call.
func (c *spdCluster) login(t *testing.T, i int, protocol string, cert tls.Certificate) (*sdk.Client, error) {
	t.Helper()
	client, err := c.connect(t, i, protocol, cert)
	if err != nil {
		return nil, err
	}
	return client, c.read(t, client)
}

// open opens the caller's sessions. A member learns of the tenant's authority
// on its own, so the first login on each is waited for.
func (c *spdCluster) open(t *testing.T, name string, cert tls.Certificate, watched bool) *spdCaller {
	t.Helper()
	caller := &spdCaller{name: name, cert: cert}
	for i := range c.nodes {
		for protocol := range spdDialers {
			s := &spdSession{protocol: protocol, where: fmt.Sprintf("member %d over %s", i+1, protocol)}
			awaitClusterCondition(t, spdSettle, name+"'s login on "+s.where, func() error {
				var err error
				s.client, err = c.login(t, i, protocol, cert)
				return err
			})
			if watched {
				s.watch = c.openWatch(t, s.client, name)
			}
			caller.sessions = append(caller.sessions, s)
		}
	}
	if watched {
		c.requireWatchesDeliver(t, caller)
	}
	return caller
}

func spdWatchedKey(name string) string { return "spd/watched/" + name }

func (c *spdCluster) openWatch(t *testing.T, client *sdk.Client, name string) <-chan transport.WatchResponse {
	t.Helper()
	scoped, err := client.DatabaseScoped(spdDatabase)
	if err != nil {
		t.Fatalf("DatabaseScoped: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ch, err := scoped.Watch().Watch(ctx, spdWatchedKey(name), transport.WatchOptions{})
	if err != nil {
		t.Fatalf("open the watch of %s: %v", name, err)
	}
	return ch
}

// renewRESTWatch opens the watch of a REST session anew. The REST listener
// lets a response be written for 30 seconds, so a watch opened earlier than
// that ends at its next write, whoever holds it, and proves nothing about its
// caller.
func (c *spdCluster) renewRESTWatch(t *testing.T, caller *spdCaller, s *spdSession) {
	t.Helper()
	if s.protocol == "rest" {
		s.watch = c.openWatch(t, s.client, caller.name)
	}
}

func (c *spdCluster) renewRESTWatches(t *testing.T, caller *spdCaller) {
	t.Helper()
	for _, s := range caller.sessions {
		c.renewRESTWatch(t, caller, s)
	}
}

// requireWatchesDeliver writes caller's watched key until every session's
// watch has delivered an event.
func (c *spdCluster) requireWatchesDeliver(t *testing.T, caller *spdCaller) {
	t.Helper()
	c.renewRESTWatches(t, caller)
	for _, s := range caller.sessions {
		// Events of the writes before are no answer to the ones below.
		for drained := false; !drained; {
			select {
			case resp, open := <-s.watch:
				if !open || resp.Canceled {
					t.Fatalf("%s: the watch on %s ended: %v", caller.name, s.where, resp.Err())
				}
			default:
				drained = true
			}
		}
	}
	for _, s := range caller.sessions {
		c.renewRESTWatch(t, caller, s)
		awaitClusterCondition(t, spdSettle, "event on "+s.where, func() error {
			c.put(t, spdWatchedKey(caller.name))
			select {
			case resp, open := <-s.watch:
				if !open || resp.Canceled {
					t.Fatalf("%s: the watch on %s ended: %v", caller.name, s.where, resp.Err())
				}
				return nil
			case <-time.After(time.Second):
				return fmt.Errorf("no event yet")
			}
		})
	}
}

// createService creates the record name with a certificate bound to it, and
// opens the service's sessions.
func (c *spdCluster) createService(t *testing.T, name string) (*transport.ServicePrincipal, *spdCaller) {
	t.Helper()
	p, err := c.admin.ServicePrincipals().CreateServicePrincipal(spdContext(t), &transport.CreateServicePrincipalRequest{Name: name})
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	if _, err := c.admin.ServicePrincipals().BindServicePrincipalCertificate(spdContext(t), &transport.BindServicePrincipalCertificateRequest{
		ID: p.ID, Issuer: c.issuer, Name: name,
	}); err != nil {
		t.Fatalf("bind the certificate of %s: %v", name, err)
	}
	kp, err := c.issuing.Issue(t.TempDir(), qrdbdharness.WithClusterTrustDomain(fwdTrustDomain),
		qrdbdharness.WithSubject(name, fwdTenantID), qrdbdharness.WithSPIFFEID(fwdTenantID, "svc/"+name))
	if err != nil {
		t.Fatalf("the certificate of %s: %v", name, err)
	}
	cert, err := kp.TLSCertificate()
	if err != nil {
		t.Fatalf("the certificate of %s: %v", name, err)
	}
	return p, c.open(t, name, cert, true)
}

// delegate has issuer make a delegation spdHolder holds, and opens the
// sessions that present it.
func (c *spdCluster) delegate(t *testing.T, what string, issuer *sdk.Client) *spdCaller {
	t.Helper()
	keyPEM, csrPEM, err := certtest.NewCSR(what)
	if err != nil {
		t.Fatalf("NewCSR: %v", err)
	}
	issued, err := issuer.Certs().IssueDelegation(spdContext(t), &transport.IssueDelegationRequest{
		Principal: spdHolder, Scope: []string{string(permission.KVGet)}, CSRPEM: string(csrPEM),
	})
	if err != nil {
		t.Fatalf("issue %s: %v", what, err)
	}
	cert, err := tls.X509KeyPair([]byte(issued.CertPEM), keyPEM)
	if err != nil {
		t.Fatalf("the key pair of %s: %v", what, err)
	}
	return c.open(t, what, cert, false)
}

// requireRefused requires that every open session's next call and every new
// login of caller is refused as unauthenticated, on every member, and that
// every watch it had open ends with that refusal. Nothing of the first two is
// waited for.
func (c *spdCluster) requireRefused(t *testing.T, caller *spdCaller) {
	t.Helper()
	refused := func(what string, err error) {
		if err == nil {
			t.Errorf("%s: %s was answered", caller.name, what)
		} else if !strings.Contains(strings.ToLower(err.Error()), "unauthenticated") {
			t.Errorf("%s: %s = %v, want it refused as unauthenticated", caller.name, what, err)
		}
	}
	for _, s := range caller.sessions {
		refused("the next call on "+s.where, c.read(t, s.client))
	}
	for i := range c.nodes {
		for protocol := range spdDialers {
			_, err := c.login(t, i, protocol, caller.cert)
			refused(fmt.Sprintf("a new login on member %d over %s", i+1, protocol), err)
		}
	}
	var ending sync.WaitGroup
	for _, s := range caller.sessions {
		if s.watch == nil {
			continue
		}
		ending.Go(func() {
			limit := time.After(spdWatchEnd)
			for {
				select {
				case resp, open := <-s.watch:
					if !open {
						t.Errorf("%s: the watch on %s ended with no reason", caller.name, s.where)
						return
					}
					if resp.Canceled {
						refused("the watch on "+s.where, resp.Err())
						return
					}
				case <-limit:
					t.Errorf("%s: the watch on %s is still open", caller.name, s.where)
					return
				}
			}
		})
	}
	ending.Wait()
}

// requireServed requires that every open session of caller is served.
func (c *spdCluster) requireServed(t *testing.T, caller *spdCaller, when string) {
	t.Helper()
	for _, s := range caller.sessions {
		if err := c.read(t, s.client); err != nil {
			t.Errorf("%s, %s: the call on %s = %v", caller.name, when, s.where, err)
		}
	}
}

// TestServicePrincipalDisable_EndsItOnEveryMember: three members, and services
// connected to each over every network transport. Disabling or deleting one
// through the first member ends its sessions, its watches and its logins on
// every member, with the delegations it held and made, and nothing of another
// service's.
func TestServicePrincipalDisable_EndsItOnEveryMember(t *testing.T) {
	c := startSPDCluster(t)
	holder, holderSessions := c.createService(t, spdHolder)
	maker, makerSessions := c.createService(t, spdMaker)
	leaver, leaverSessions := c.createService(t, spdLeaver)
	_, staysSessions := c.createService(t, spdStays)

	held := c.delegate(t, "a delegation the administrator made", c.admin)
	made := c.delegate(t, "a delegation "+spdMaker+" made", makerSessions.sessions[0].client)

	principals := c.admin.ServicePrincipals()
	c.renewRESTWatches(t, makerSessions)
	if _, err := principals.DisableServicePrincipal(spdContext(t), maker.ID); err != nil {
		t.Fatalf("disable %s: %v", spdMaker, err)
	}
	c.requireRefused(t, made)
	c.requireRefused(t, makerSessions)
	c.requireServed(t, held, "after "+spdMaker+" was disabled")
	c.requireServed(t, holderSessions, "after "+spdMaker+" was disabled")

	c.renewRESTWatches(t, holderSessions)
	if _, err := principals.DisableServicePrincipal(spdContext(t), holder.ID); err != nil {
		t.Fatalf("disable %s: %v", spdHolder, err)
	}
	c.requireRefused(t, held)
	c.requireRefused(t, holderSessions)
	c.requireServed(t, leaverSessions, "before its delete")

	c.renewRESTWatches(t, leaverSessions)
	if err := principals.DeleteServicePrincipal(spdContext(t), leaver.ID); err != nil {
		t.Fatalf("delete %s: %v", spdLeaver, err)
	}
	c.requireRefused(t, leaverSessions)

	c.requireServed(t, staysSessions, "after the others ended")
	c.requireWatchesDeliver(t, staysSessions)
}
