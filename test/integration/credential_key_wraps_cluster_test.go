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
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// credKeyBudget bounds the wait for a member to answer with a credential: the
// store seals values only once the cluster has activated the format, and a
// member without a wrapping asks the others for the data key.
const credKeyBudget = 90 * time.Second

// credKeyWrapper is a software key wrapper under a name of its own, as a
// wrapper over a member's own device has.
type credKeyWrapper struct {
	credentials.KeyWrapper
	name string
}

func (w credKeyWrapper) Name() string { return w.name }

// embeddedWithKeyWrapper makes a cluster node an embedded one whose credential
// data key is wrapped by its own wrapper.
func embeddedWithKeyWrapper(t *testing.T, name string, seed byte) fwdEmbedded {
	t.Helper()
	w, err := credentials.NewSoftwareKeyWrapper(bytes.Repeat([]byte{seed}, 32))
	require.NoError(t, err)
	return func(*testCA) []qrdbnode.NodeOption {
		return []qrdbnode.NodeOption{qrdbnode.WithCredentialKeyWrapper(credKeyWrapper{KeyWrapper: w, name: name})}
	}
}

// credStoreHTTP stores a credential through the node at adminPort.
func credStoreHTTP(t *testing.T, client *http.Client, adminPort int, name, value string) {
	t.Helper()
	var body []byte
	var st int
	if !pollUntil(credKeyBudget, 300*time.Millisecond, func() bool {
		body, st = iraftAPIPost(t, client, fmt.Sprintf("https://127.0.0.1:%d/v1/credentials/store", adminPort),
			map[string]any{"name": name, "value": base64.StdEncoding.EncodeToString([]byte(value))})
		return st == http.StatusNoContent
	}) {
		t.Fatalf("store credential %s through port %d: status %d, body %s", name, adminPort, st, body)
	}
}

// requireCredentialHTTP waits until the node at adminPort reads the credential
// with the value want.
func requireCredentialHTTP(t *testing.T, client *http.Client, adminPort int, name, want string) {
	t.Helper()
	var body []byte
	var st int
	if !pollUntil(credKeyBudget, 300*time.Millisecond, func() bool {
		body, st = iraftAPIGetTolerant(t, client,
			fmt.Sprintf("https://127.0.0.1:%d/v1/credentials/%s/value", adminPort, name))
		return st == http.StatusOK
	}) {
		t.Fatalf("read credential %s through port %d: status %d, body %s", name, adminPort, st, body)
	}
	var got struct {
		Value []byte `json:"value"`
	}
	require.NoError(t, json.Unmarshal(body, &got))
	require.Equal(t, want, string(got.Value), "credential %s through port %d", name, adminPort)
}

// credKeyWrappers returns the name of the wrapper of every member's wrapping of
// the data key of tenantID's store (empty: the system store), as the node at
// adminPort reports them.
func credKeyWrappers(t *testing.T, client *http.Client, adminPort int, tenantID string) map[uint64]string {
	t.Helper()
	var body []byte
	var st int
	if !pollUntil(credKeyBudget, 300*time.Millisecond, func() bool {
		body, st = iraftAPIGetTolerant(t, client,
			fmt.Sprintf("https://127.0.0.1:%d/v1/credentials/key-status", adminPort))
		return st == http.StatusOK
	}) {
		t.Fatalf("credential key status through port %d: status %d, body %s", adminPort, st, body)
	}
	var status transport.CredentialKeyStatusResponse
	require.NoError(t, json.Unmarshal(body, &status))
	wrappers := map[uint64]string{}
	for _, w := range status.Wrappings {
		if w.TenantID == tenantID {
			wrappers[w.ReplicaID] = w.Wrapper
		}
	}
	return wrappers
}

// TestCredentialKeyWraps_ThreeMembersThreeWrappers stores a credential through
// one member of a cluster whose three members each wrap the data key with a
// wrapper of their own, and reads it through every member: the two that did not
// make the data key took it from a member that has it.
func TestCredentialKeyWraps_ThreeMembersThreeWrappers(t *testing.T) {
	c := startFwdClusterWith(t, 3, map[int]fwdEmbedded{
		1: embeddedWithKeyWrapper(t, "wrapper-b", 2),
		2: embeddedWithKeyWrapper(t, "wrapper-c", 3),
	}, false)

	for _, store := range []struct {
		name   string
		client *http.Client
	}{{"system", c.sys}, {"tenant", c.admin}} {
		credential := store.name + "-credential"
		credStoreHTTP(t, store.client, c.nodes[1].admin, credential, "value of "+store.name)
		for _, n := range c.nodes {
			requireCredentialHTTP(t, store.client, n.admin, credential, "value of "+store.name)
		}
	}

	for _, n := range c.nodes {
		for _, tenantID := range []string{"", fwdTenantID} {
			got := credKeyWrappers(t, c.sys, n.admin, tenantID)
			require.Len(t, got, 3, "store %q", tenantID)
			require.Equal(t, "wrapper-b", got[2])
			require.Equal(t, "wrapper-c", got[3])
			require.NotContains(t, []string{"", "wrapper-b", "wrapper-c"}, got[1])
		}
	}

	// A write through each member is read through every other one: they all
	// hold the one data key.
	for i, w := range c.nodes {
		credential := fmt.Sprintf("written-by-%d", i+1)
		credStoreHTTP(t, c.sys, w.admin, credential, credential)
		for _, r := range c.nodes {
			requireCredentialHTTP(t, c.sys, r.admin, credential, credential)
		}
	}
}

// TestCredentialKeyWraps_AddedAndRemovedMember adds a third member to a cluster
// that already keeps a credential. The new member reads it, and has a wrapping
// of its own once it stores one; removing the member removes that wrapping, and the
// members that stay still read the credential.
func TestCredentialKeyWraps_AddedAndRemovedMember(t *testing.T) {
	const name, value = "kept", "stored before the member came"

	raftPorts := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	noisePorts := allocateTCPPorts(t, 3)
	joinPorts := allocateTCPPorts(t, 3)
	peerAdminURLs := make(map[string]string, 3)
	addrs := make([]string, 3)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		peerAdminURLs[addrs[i]] = fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])
	}

	// Two founders, the second under a leaf the first one's CA signed; see
	// TestCluster_JoinThroughSurvivingMemberAfterCAGeneratorRemoved for why
	// they are started and brought up in this order.
	bin := buildBinary(t)
	key2, key2PEM, identity2 := generateNodeKeypairAndIdentity(t)
	founders := fmt.Sprintf("1=%s,2=%s", addrs[0], addrs[1])
	node1 := startFoundingSelfIssuedCANode(t, bin, raftPorts[0], adminPorts[0], grpcPorts[0], noisePorts[0], joinPorts[0],
		founders, "2="+identity2, peerAdminURLs)
	caKey := filepath.Join(node1.dataDir, "ca-key.pem")
	leaf2 := signCertWithCA(t, node1.caPath, caKey, nodeLeafTemplate("node2"), &key2.PublicKey)
	adminKey2, _, _ := generateNodeKeypairAndIdentity(t)
	adminCert2 := signCertWithCA(t, node1.caPath, caKey, adminCertTemplate(t), &adminKey2.PublicKey)
	soCert2 := systemSOCertPEM(t, node1.caPath, caKey)
	node2 := startSecondFounderExplicitTLS(t, bin, raftPorts[1], adminPorts[1], grpcPorts[1],
		founders, "1="+node1.identity, node1.caPath, leaf2, key2PEM, peerAdminURLs)
	creds := t.TempDir()
	bootAdminIdentity(t, buildCLIBinary(t), node1.caPath, node1.adminPort, "SOPIN-node1-wraps", "USERPIN-node1-wraps",
		filepath.Join(creds, "admin-cert.pem"), filepath.Join(creds, "admin-key.pem"), "",
		"--barrier-strategy", "none")
	ceremonyBringUpBarrierWithCertHTTP(t, node2.client, node2.adminPort, adminCert2, soCert2)
	waitForHealthy(t, node1.dataDir, 90*time.Second)
	waitForHealthy(t, node2.dataDir, 90*time.Second)

	// A value stored before the cluster activated the sealed format is kept as
	// it is and makes no data key, so it is stored until there is one.
	if !pollUntil(credKeyBudget, 500*time.Millisecond, func() bool {
		credStoreHTTP(t, node1.client, node1.adminPort, name, value)
		return len(credKeyWrappers(t, node1.client, node1.adminPort, "")) > 0
	}) {
		t.Fatal("storing a credential made no data key")
	}
	requireCredentialHTTP(t, node2.client, node2.adminPort, name, value)
	require.NotContains(t, credKeyWrappers(t, node1.client, node1.adminPort, ""), uint64(3))

	token := mintJoinTokenHTTP(t, node1.client, node1.adminPort, addrs[2])
	node3 := startJoiningSelfIssuedCANode(t, bin, 3, raftPorts[2], adminPorts[2], grpcPorts[2], noisePorts[2], joinPorts[2],
		founders+",3="+addrs[2], fmt.Sprintf("1=%s,2=%s", node1.identity, node2.identity), node1, token, peerAdminURLs)
	// Admitted at once: a joiner that sees no leader in time exits.
	addMemberHTTP(t, node1.client, node1.adminPort, 1, 3, node3.raftAddr, node3.identity)
	finishJoiningNode(t, node3)
	waitForHealthy(t, node3.dataDir, 60*time.Second)

	requireCredentialHTTP(t, node3.client, node3.adminPort, name, value)
	// These members have no wrapper of their own: the new one reads with the
	// key-wrap key they share and writes its wrapping at its first write.
	credStoreHTTP(t, node3.client, node3.adminPort, "added", "by the new member")
	require.Contains(t, credKeyWrappers(t, node1.client, node1.adminPort, ""), uint64(3), "the added member wrote no wrapping")

	var st int
	var body string
	if !pollUntil(credKeyBudget, 500*time.Millisecond, func() bool {
		st, body = removeMemberHTTP(t, node1.client, node1.adminPort, 1, 3)
		return st == http.StatusOK
	}) {
		t.Fatalf("remove the added member: status %d, body %s", st, body)
	}
	for _, n := range []*clusterCAAnchorNode{node1, node2} {
		require.NotContains(t, credKeyWrappers(t, n.client, n.adminPort, ""), uint64(3), "the removed member's wrapping is still there")
		requireCredentialHTTP(t, n.client, n.adminPort, name, value)
	}
}
