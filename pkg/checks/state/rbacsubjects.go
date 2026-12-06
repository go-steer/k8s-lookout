// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package state

// Binding subjects that name a ServiceAccount nobody created (#901).
//
// The claim: a RoleBinding or ClusterRoleBinding grants a role to a
// ServiceAccount that does not exist, so the grant reaches nobody.
//
// The look-alike is the common, healthy one: a binding applied before
// its ServiceAccount (a Helm chart or a GitOps sync ordering RBAC
// first, an operator that creates the ServiceAccount on demand, a
// feature that is off). On its own that is info, and it is reported
// only by the target-free sweep (`state edges --namespace` / `-A`).
//
// What turns it into a likely fault is a second fact in the same
// namespace: a workload running as a ServiceAccount that no binding
// names at all. A binding that names a ServiceAccount nobody runs as,
// beside a workload whose ServiceAccount nobody binds, is the shape of
// a typo or a rename (the RoleBinding says report-runner, the
// Deployment runs as report-scheduler and is refused by the API).
// That is a warning, and it names the unbound ServiceAccount so the
// two halves of the mixup sit on one line.
//
// "Names" means directly: a ServiceAccount subject, or the User
// system:serviceaccount:<ns>:<name>. A grant through the
// system:serviceaccounts groups reaches every ServiceAccount alike and
// says nothing about which one a binding author meant.
//
// Scope: with --workload the check is symptom-led — it runs only when
// the target's own ServiceAccount is unbound, and reports only the
// dangling subjects in the target's namespace, so a bundle about a
// healthy, bound workload never lists another team's RBAC. Both forms
// require the unbound ServiceAccount to be one a workload names
// explicitly: almost every namespace has pods running as an unbound
// `default` that never call the API, which would make every dangling
// subject a warning, and a workload that forgot its
// serviceAccountName while its intended ServiceAccount exists has no
// dangling subject to report anyway (its 403 names `default`, which
// is the tell). `lookout scan` runs only the --workload form, on
// the workloads stage 1 flagged: a dangling subject is not itself an
// incident, and the mixup it can cause shows up as a failing workload,
// which is where scan drills. Bindings the addon manager reconciles
// are skipped, as `audit rbac` skips them: their remedy is not the
// operator's to apply.

import (
	"fmt"
	"sort"
	"strings"

	rbacv1 "k8s.io/api/rbac/v1"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const kindRBACSubjectMissing = "edge.rbac_subject_missing"

// danglingSubject is one binding subject naming a missing
// ServiceAccount.
type danglingSubject struct {
	bindingKind string // RoleBinding | ClusterRoleBinding
	bindingNS   string // "" for a ClusterRoleBinding
	bindingName string
	saNS        string
	saName      string
	roleRef     string // <Kind>/<name>
}

// danglingSubjects lists every binding subject naming a ServiceAccount
// this pass listed the namespace of and did not find. Nil when the
// ServiceAccounts List was not read: absence then says nothing.
func (ix *index) danglingSubjects() []danglingSubject {
	if ix.unread("", "serviceaccounts") {
		return nil
	}
	var out []danglingSubject
	collect := func(kind, bindingNS, name string, labels map[string]string, subjects []rbacv1.Subject, ref rbacv1.RoleRef) {
		if labels[labelAddonManagerMode] == valueAddonManagerReconcile {
			return
		}
		seen := map[string]bool{}
		for _, s := range subjects {
			saNS, saName, ok := subjectServiceAccount(s, bindingNS)
			if !ok || seen[key(saNS, saName)] {
				continue
			}
			seen[key(saNS, saName)] = true
			if ix.listNS != "" && saNS != ix.listNS {
				continue // that namespace's ServiceAccounts were not listed
			}
			if ix.serviceAccounts[key(saNS, saName)] != nil {
				continue
			}
			out = append(out, danglingSubject{
				bindingKind: kind, bindingNS: bindingNS, bindingName: name,
				saNS: saNS, saName: saName, roleRef: ref.Kind + "/" + ref.Name,
			})
		}
	}
	for _, rb := range ix.roleBindings {
		collect("RoleBinding", rb.Namespace, rb.Name, rb.Labels, rb.Subjects, rb.RoleRef)
	}
	for _, crb := range ix.clusterRoleBindings {
		collect("ClusterRoleBinding", "", crb.Name, crb.Labels, crb.Subjects, crb.RoleRef)
	}
	return out
}

// subjectServiceAccount resolves a subject that names one
// ServiceAccount: a ServiceAccount subject (its namespace defaulting
// to the RoleBinding's), or a User in the token's username form.
func subjectServiceAccount(s rbacv1.Subject, bindingNS string) (string, string, bool) {
	switch s.Kind {
	case rbacv1.ServiceAccountKind:
		ns := s.Namespace
		if ns == "" {
			ns = bindingNS
		}
		if ns == "" || s.Name == "" {
			return "", "", false
		}
		return ns, s.Name, true
	case rbacv1.UserKind:
		rest, ok := strings.CutPrefix(s.Name, "system:serviceaccount:")
		if !ok {
			return "", "", false
		}
		ns, name, ok := strings.Cut(rest, ":")
		if !ok || ns == "" || name == "" {
			return "", "", false
		}
		return ns, name, true
	}
	return "", "", false
}

// serviceAccounts is the set of ServiceAccounts the workload's pods
// run as — from its pods, or from its pod template when it has none
// (scaled to zero, or failing to create them). An unset
// serviceAccountName is "default", the one the API server assigns.
func (e *edgeScan) serviceAccounts() map[string]bool {
	sas := map[string]bool{}
	for _, p := range e.pods {
		sa := p.Spec.ServiceAccountName
		if sa == "" {
			sa = "default"
		}
		sas[sa] = true
	}
	if len(e.pods) == 0 {
		if tpl, ok := e.ix.templates[e.wl.Kind+"/"+key(e.wl.Namespace, e.wl.Name)]; ok {
			sa := tpl.serviceAccount
			if sa == "" {
				sa = "default"
			}
			sas[sa] = true
		}
	}
	return sas
}

// bindingsRead reports whether both binding Lists were read, the
// precondition for claiming a ServiceAccount has no bindings.
func (ix *index) bindingsRead() bool {
	return !ix.unread(rbacGroup, "rolebindings") && !ix.unread(rbacGroup, "clusterrolebindings")
}

// checkRBACSubjects is the --workload form: dangling subjects in the
// target's namespace, reported only when the target runs as a
// ServiceAccount no binding names.
func (e *edgeScan) checkRBACSubjects() {
	if !e.ix.bindingsRead() {
		return
	}
	sas := e.serviceAccounts()
	var unbound []string
	for _, sa := range sortedKeys(sas) {
		// An unbound default is every API-free pod's nominal state, not
		// half of a mixup (see the file comment).
		if sa != "default" && !e.ix.hasDirectBinding(e.wl.Namespace, sa) {
			unbound = append(unbound, sa)
		}
	}
	if len(unbound) == 0 {
		return
	}
	for _, d := range e.ix.danglingSubjects() {
		if d.saNS != e.wl.Namespace || sas[d.saName] {
			continue
		}
		f := d.finding(emit.SeverityWarning, unbound, nil)
		f.Message = fmt.Sprintf("%s %s grants %s to ServiceAccount %s, which does not exist; no binding names %s, which this workload runs as — probably the subject the binding meant",
			d.bindingKind, d.bindingName, d.roleRef, d.saName, strings.Join(unbound, ", "))
		f.Details = append([]emit.Field{{Key: "workload", Value: e.wl.String()}}, f.Details...)
		e.add(f)
	}
}

// BindingSubjectFindings is the target-free form, run by `state edges
// --namespace` / `-A`: every dangling subject in scope, a warning when
// a running workload in its namespace explicitly runs as a
// ServiceAccount no binding names, info otherwise.
func (c *Cluster) BindingSubjectFindings() []emit.Finding {
	ix := c.ix
	dangling := ix.danglingSubjects()
	if len(dangling) == 0 {
		return nil
	}
	// unbound[ns][sa] = the workloads running as it.
	unbound := map[string]map[string][]string{}
	if ix.bindingsRead() {
		for _, wl := range allTopWorkloads(c) {
			sa, ok := c.runningServiceAccount(wl)
			if !ok || sa == "" || sa == "default" || ix.hasDirectBinding(wl.Namespace, sa) {
				continue
			}
			if unbound[wl.Namespace] == nil {
				unbound[wl.Namespace] = map[string][]string{}
			}
			unbound[wl.Namespace][sa] = append(unbound[wl.Namespace][sa], wl.Kind+"/"+wl.Name)
		}
	}
	var out []emit.Finding
	for _, d := range dangling {
		cands := unbound[d.saNS]
		if len(cands) == 0 {
			f := d.finding(emit.SeverityInfo, nil, nil)
			f.Message = fmt.Sprintf("%s %s grants %s to ServiceAccount %s/%s, which does not exist, so the grant reaches nobody (often a binding applied before its ServiceAccount)",
				d.bindingKind, d.bindingName, d.roleRef, d.saNS, d.saName)
			out = append(out, f)
			continue
		}
		sas := sortedKeys(cands)
		var users []string
		for _, sa := range sas {
			users = append(users, cands[sa]...)
		}
		sort.Strings(users)
		f := d.finding(emit.SeverityWarning, sas, users)
		f.Message = fmt.Sprintf("%s %s grants %s to ServiceAccount %s/%s, which does not exist; no binding names %s, which %s runs as — probably the subject the binding meant",
			d.bindingKind, d.bindingName, d.roleRef, d.saNS, d.saName, strings.Join(sas, ", "), capList(users, 3))
		out = append(out, f)
	}
	return out
}

// runningServiceAccount is the ServiceAccount a top-level workload
// runs as (its template's, or a bare pod's), false for one asking for
// zero replicas: an unbound ServiceAccount nothing runs as is not
// half of a mixup anyone has noticed.
func (c *Cluster) runningServiceAccount(wl emit.WorkloadRef) (string, bool) {
	if wl.Kind == "Pod" {
		p := c.ix.pods[key(wl.Namespace, wl.Name)]
		if p == nil {
			return "", false
		}
		return p.Spec.ServiceAccountName, true
	}
	tpl, ok := c.ix.templates[wl.Kind+"/"+key(wl.Namespace, wl.Name)]
	if !ok || tpl.scaledToZero {
		return "", false
	}
	return tpl.serviceAccount, true
}

// finding renders one dangling subject. likely lists the unbound
// ServiceAccounts, usedBy the workloads running as them.
func (d danglingSubject) finding(severity string, likely, usedBy []string) emit.Finding {
	details := []emit.Field{{Key: "service_account", Value: d.saName}}
	if d.bindingKind == "ClusterRoleBinding" {
		details = append(details, emit.Field{Key: "subject_namespace", Value: d.saNS})
	}
	details = append(details, emit.Field{Key: "role_ref", Value: d.roleRef})
	if len(likely) > 0 {
		details = append(details, emit.Field{Key: "likely_service_account", Value: capList(likely, 3)})
	}
	if len(usedBy) > 0 {
		details = append(details, emit.Field{Key: "used_by", Value: capList(usedBy, 3)})
	}
	return emit.Finding{
		Kind:         kindRBACSubjectMissing,
		Severity:     severity,
		Namespace:    d.bindingNS,
		KindOfObject: d.bindingKind,
		Name:         d.bindingName,
		Reason:       "SubjectNotFound",
		Details:      details,
	}
}
