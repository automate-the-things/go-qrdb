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
	// target is the tenant the call acts in.
	target string
	record ServiceRecord
}

// resolveService reads the subject's record, once, and only for a service
// when one of policies names services. target is the tenant the call acts in.
func (e *PolicyEvaluator) resolveService(ctx context.Context, policies []*CompiledPolicy, subject *Subject, target string) (serviceSubject, error) {
	svc := serviceSubject{subjectID: subject.ID, tenantID: tenantid.Normalize(subject.TenantID), target: tenantid.Normalize(target)}
	name, isService := strings.CutPrefix(subject.ID, auth.ServicePrincipalSubjectPrefix)
	if !isService || name == "" {
		return svc, nil
	}
	svc.name = name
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

// serviceIDEntry marks an entry that is a record's identifier. A service name
// holds no ':', so no name reads as an identifier.
const serviceIDEntry = "id:"

// denied reports whether a deny's service entries name the subject: by its
// subject identifier, its name, or "id:" and its record's identifier. The
// state of the record does not matter.
func (s serviceSubject) denied(entries map[string]bool) bool {
	return entries[s.subjectID] ||
		(s.name != "" && entries[s.name]) ||
		(s.record.ID != "" && entries[serviceIDEntry+s.record.ID])
}

// admittedBy reports whether an allow in policyTenant can apply to the
// subject at all. A service in a tenant other than its own is admitted by that
// tenant's policies only, never by a platform-wide one of the system tenant.
func (s serviceSubject) admittedBy(policyTenant string) bool {
	return s.name == "" || s.tenantID == s.target || tenantid.Normalize(policyTenant) == s.target
}

// allowedBy reports whether the service entries of an allow in policyTenant
// name the subject: only a service whose record is active and in that tenant.
func (s serviceSubject) allowedBy(policyTenant string) func(entries map[string]bool) bool {
	return func(entries map[string]bool) bool {
		return s.name != "" && s.record.ID != "" && s.record.Active &&
			tenantid.Normalize(policyTenant) == s.tenantID && s.denied(entries)
	}
}
