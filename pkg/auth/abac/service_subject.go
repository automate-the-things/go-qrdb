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

package abac

import (
	"context"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ServiceRecord is what a policy needs of a service principal's record. The
// zero value is a service with no record.
type ServiceRecord struct {
	// ID is the record's identifier.
	ID string
	// Active is false for a disabled principal.
	Active bool
}

// ServiceResolver finds the record of the service principal name in tenantID.
// It returns the zero ServiceRecord when there is none, and an error only when
// it cannot tell; the evaluation then fails and the call is refused.
type ServiceResolver interface {
	ResolveService(ctx context.Context, tenantID, name string) (ServiceRecord, error)
}

// WithServiceResolver resolves the service subjects of policies to their
// records. Without one no service has a record, so no allow that names a
// service applies.
func WithServiceResolver(resolver ServiceResolver) Option {
	return func(o *decoratorOptions) { o.services = resolver }
}

// serviceSubject is the request's subject as a service principal. name is
// empty for any other subject.
type serviceSubject struct {
	subjectID string
	name      string
	tenantID  string
	// uri is the SPIFFE ID that names the principal together with its own
	// tenant, spiffe://<tenant>/svc/<name>. It is empty when the two make
	// none, and then no policy of another tenant can name the principal.
	uri    string
	record ServiceRecord
	// foreign is true for a service principal acting in a tenant that is not
	// its own, target.
	foreign bool
	target  string
}

// resolveService reads the subject's record, once, and only for a service
// when one of policies names services. The record is the one in the subject's
// own tenant, whichever tenant the request acts in.
func (e *PolicyEvaluator) resolveService(ctx context.Context, policies []*CompiledPolicy, subject *Subject, target string) (serviceSubject, error) {
	svc := serviceSubject{
		subjectID: subject.ID,
		tenantID:  tenantid.Normalize(subject.TenantID),
		target:    tenantid.Normalize(target),
	}
	svc.foreign = isForeignService(subject, target)
	name, isService := strings.CutPrefix(subject.ID, auth.ServicePrincipalSubjectPrefix)
	if !isService || name == "" {
		return svc, nil
	}
	svc.name = name
	svc.uri = spiffe.ID{TrustDomain: svc.tenantID, Kind: spiffe.KindService, Name: name}.String()
	if e.services == nil {
		return svc, nil
	}
	for _, policy := range policies {
		if policy.SubjectMatcher == nil || len(policy.SubjectMatcher.Services) == 0 {
			continue
		}
		record, err := e.services.ResolveService(ctx, svc.tenantID, name)
		if err != nil {
			return serviceSubject{}, err
		}
		svc.record = record
		return svc, nil
	}
	return svc, nil
}

// isForeignService reports whether subject is, or claims to be, a service
// principal of a tenant other than target. It is auth.IsServicePrincipal read
// from a policy subject, whose attributes are the identity's metadata.
func isForeignService(subject *Subject, target string) bool {
	_, marked := subject.Attributes[auth.ServicePrincipalMetadataKey]
	return (marked || strings.HasPrefix(subject.ID, auth.ServicePrincipalSubjectPrefix)) &&
		tenantid.Normalize(subject.TenantID) != tenantid.Normalize(target)
}

// denied reports whether a deny's service entries name the subject. The state
// of the record does not matter.
func (s serviceSubject) denied(entries map[string]bool) bool {
	return entries[s.subjectID] ||
		(s.name != "" && entries[s.name]) ||
		(s.uri != "" && entries[s.uri]) ||
		(s.record.ID != "" && entries[s.record.ID])
}

// allowedBy reports whether the service entries of an allow in policyTenant
// name the subject: only a service whose record is active and in that tenant.
func (s serviceSubject) allowedBy(policyTenant string) func(entries map[string]bool) bool {
	return func(entries map[string]bool) bool {
		return s.name != "" && s.record.ID != "" && s.record.Active &&
			tenantid.Normalize(policyTenant) == s.tenantID && s.denied(entries)
	}
}

// admittedBy reports whether policy may allow a foreign service anything: it
// is a policy of the target tenant whose service entries name the service
// together with its own tenant, and the service's record is active. No other
// selector admits it, not even one that matches everybody, and neither does a
// policy of its own tenant or of the system tenant.
//
// A principal of the system tenant is never admitted: the platform's own
// services reach a tenant's data only through a delegation that tenant issued.
func (s serviceSubject) admittedBy(policy *CompiledPolicy) bool {
	return s.uri != "" && !tenantid.IsSystem(s.tenantID) && s.record.ID != "" && s.record.Active &&
		policy.SubjectMatcher != nil && policy.SubjectMatcher.Services[s.uri] &&
		tenantid.Normalize(policy.Tenant) == s.target
}
