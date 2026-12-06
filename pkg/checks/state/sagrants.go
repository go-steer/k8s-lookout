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

// What a workload's ServiceAccount is bound to (#901). A pod that
// crash-loops on an API 403 shows its ServiceAccount in the spec and
// the refusal in its logs; the next read a kubectl user makes is the
// bindings naming that ServiceAccount, and until this join no triage
// tool made it. The answer is the binding->role pairs, never the
// rules: the role names are the join, and with the refusal's
// verb/resource beside them a reader can tell "bound to the wrong
// thing" from "bound to nothing" without another call.

import (
	"strings"

	rbacv1 "k8s.io/api/rbac/v1"
)

// ServiceAccountGrants is what one LoadCluster pass knows about the
// RBAC of one ServiceAccount.
type ServiceAccountGrants struct {
	// Missing is true when the ServiceAccounts List was read and holds
	// no such object. False when it exists or was not read.
	Missing bool
	// Grants are the bindings naming the ServiceAccount, as
	// "<BindingKind>/<name>-><RoleKind>/<name>", RoleBindings first,
	// each kind in name order. A RoleBinding in another namespace is
	// "RoleBinding/<ns>/<name>"; a roleRef the Role/ClusterRole Lists
	// did not find carries "(missing)"; a grant reaching the
	// ServiceAccount through the system:serviceaccounts[:<ns>] group
	// rather than by name carries "(group)".
	Grants []string
	// Unread names the binding Lists this pass did not read
	// ("rolebindings", "clusterrolebindings"). With any set, an empty
	// Grants means unknown, not none.
	Unread []string
}

// ServiceAccountGrants reports the bindings naming namespace/name. It
// reads only what the List pass loaded: RoleBindings in the listed
// namespace (every namespace with -A) and every ClusterRoleBinding.
func (c *Cluster) ServiceAccountGrants(namespace, name string) ServiceAccountGrants {
	ix := c.ix
	var g ServiceAccountGrants
	if !ix.unread("", "serviceaccounts") && ix.serviceAccounts[key(namespace, name)] == nil {
		g.Missing = true
	}
	for _, res := range []string{"rolebindings", "clusterrolebindings"} {
		if ix.unread(rbacGroup, res) {
			g.Unread = append(g.Unread, res)
		}
	}
	roleRef := func(bindingNS string, ref rbacv1.RoleRef) string {
		s := ref.Kind + "/" + ref.Name
		switch ref.Kind {
		case "Role":
			if !ix.unread(rbacGroup, "roles") && !ix.roles[key(bindingNS, ref.Name)] {
				s += "(missing)"
			}
		case "ClusterRole":
			if !ix.unread(rbacGroup, "clusterroles") && !ix.clusterRoles[ref.Name] {
				s += "(missing)"
			}
		}
		return s
	}
	render := func(binding, bindingNS string, ref rbacv1.RoleRef, m subjectMatch) {
		s := binding + "->" + roleRef(bindingNS, ref)
		if m == matchGroup {
			s += "(group)"
		}
		g.Grants = append(g.Grants, s)
	}
	for _, rb := range ix.roleBindings {
		m := matchServiceAccount(rb.Subjects, rb.Namespace, namespace, name)
		if m == noMatch || (m == matchGroup && platformGroupGrant(rb.RoleRef)) {
			continue
		}
		binding := "RoleBinding/" + rb.Name
		if rb.Namespace != namespace {
			binding = "RoleBinding/" + rb.Namespace + "/" + rb.Name
		}
		render(binding, rb.Namespace, rb.RoleRef, m)
	}
	for _, crb := range ix.clusterRoleBindings {
		m := matchServiceAccount(crb.Subjects, "", namespace, name)
		if m == noMatch || (m == matchGroup && platformGroupGrant(crb.RoleRef)) {
			continue
		}
		render("ClusterRoleBinding/"+crb.Name, "", crb.RoleRef, m)
	}
	return g
}

const rbacGroup = "rbac.authorization.k8s.io"

// subjectMatch is how a binding's subjects reach a ServiceAccount.
type subjectMatch int

const (
	noMatch     subjectMatch = iota
	matchGroup               // through system:serviceaccounts or system:serviceaccounts:<ns>
	matchDirect              // by name: a ServiceAccount subject, or the User system:serviceaccount:<ns>:<name>
)

// serviceAccountUser is the username the API server authenticates a
// ServiceAccount token as, and the form a User subject can name it by.
func serviceAccountUser(namespace, name string) string {
	return "system:serviceaccount:" + namespace + ":" + name
}

// matchServiceAccount reports the strongest way subjects reach the
// ServiceAccount saNS/saName. A ServiceAccount subject with no
// namespace means the RoleBinding's own (bindingNS; "" for a
// ClusterRoleBinding, whose subjects must name one).
func matchServiceAccount(subjects []rbacv1.Subject, bindingNS, saNS, saName string) subjectMatch {
	best := noMatch
	for i := range subjects {
		s := &subjects[i]
		switch s.Kind {
		case rbacv1.ServiceAccountKind:
			subjectNS := s.Namespace
			if subjectNS == "" {
				subjectNS = bindingNS
			}
			if s.Name == saName && subjectNS == saNS {
				return matchDirect
			}
		case rbacv1.UserKind:
			if s.Name == serviceAccountUser(saNS, saName) {
				return matchDirect
			}
		case rbacv1.GroupKind:
			if s.Name == "system:serviceaccounts" || s.Name == "system:serviceaccounts:"+saNS {
				best = matchGroup
			}
		}
	}
	return best
}

// platformGroupGrant reports a group grant to one of the API server's
// bootstrap ClusterRoles (system:*). Every cluster binds the
// system:serviceaccounts group to system:service-account-issuer-discovery,
// so listing such grants would put the same discovery-only line on
// every workload and make "none" impossible to read. A grant the
// cluster's operators made to the group (view, edit, their own roles)
// is kept.
func platformGroupGrant(ref rbacv1.RoleRef) bool {
	return ref.Kind == "ClusterRole" && strings.HasPrefix(ref.Name, "system:")
}

// hasDirectBinding reports whether any loaded binding names
// saNS/saName directly (not through a group).
func (ix *index) hasDirectBinding(saNS, saName string) bool {
	for _, rb := range ix.roleBindings {
		if matchServiceAccount(rb.Subjects, rb.Namespace, saNS, saName) == matchDirect {
			return true
		}
	}
	for _, crb := range ix.clusterRoleBindings {
		if matchServiceAccount(crb.Subjects, "", saNS, saName) == matchDirect {
			return true
		}
	}
	return false
}

// unread is edgeScan.unread for callers holding only the index.
func (ix *index) unread(group, resource string) bool {
	for _, r := range ix.skipped {
		if r.Group == group && r.Resource == resource {
			return true
		}
	}
	return false
}
