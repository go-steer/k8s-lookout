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

package logs

// Kubernetes API authorization failures in application logs (#901).
//
// A pod that talks to the API server and is refused logs the server's
// own sentence — `configmaps is forbidden: User
// "system:serviceaccount:reports:report-scheduler" cannot list resource
// "configmaps" in API group "" in the namespace "reports"` — and
// usually crash-loops on it. Drain keeps the sentence but may wildcard
// exactly the tokens that matter, and a reader then has to match a
// free-text template against the ServiceAccount's grants by eye. So
// the refusal is parsed per raw line, before clustering, and its
// identity, verb, resource and scope ride on the template as fields
// that line up with the bundle's sa_grants.
//
// The match is the API server's RBAC/authorizer wording (any client
// library relays it, JSON-escaped or not), plus the three generic
// shapes a client prints when the body is lost: client-go's
// "the server does not allow access to the requested resource", the
// Python client's "ApiException: (403)", and fabric8's
// "Forbidden! Configured service account doesn't have access". A bare
// "403" is deliberately not matched: an access log full of an app's
// own 403 responses is not the API server refusing the pod.

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// q matches a double quote, optionally JSON-escaped.
const q = `\\?"`

// reAuthzDenied is the authorizer's refusal sentence.
var reAuthzDenied = regexp.MustCompile(
	`(?:User\s+` + q + `([^"\\]+)` + q + `\s+)?cannot\s+([a-z]+)\s+resource\s+` + q + `([^"\\]+)` + q +
		`(?:\s+in\s+API\s+group\s+` + q + `([^"\\]*)` + q + `)?` +
		`(?:\s+(?:in\s+the\s+namespace\s+` + q + `([^"\\]+)` + q + `|(at\s+the\s+cluster\s+scope)))?`)

// reAuthzGeneric are the client-side 403 shapes with no detail.
var reAuthzGeneric = regexp.MustCompile(
	`the server does not allow access to the requested resource|ApiException:\s*\(403\)|(?i:forbidden!\s*configured service account)`)

// authzDenial is one parsed refusal. Fields the line did not carry are
// empty.
type authzDenial struct {
	serviceAccount string // name, or <ns>/<name> outside the pod's namespace
	user           string // a non-ServiceAccount identity (system:anonymous, …)
	verb           string
	resource       string // resource[.group]
	scope          string // namespace/<ns> | cluster
}

// parseAuthz recognizes an API authorization failure in one line.
// podNS is the namespace of the pod that logged it.
func parseAuthz(text, podNS string) (authzDenial, bool) {
	m := reAuthzDenied.FindStringSubmatch(text)
	if m == nil {
		if reAuthzGeneric.MatchString(text) {
			return authzDenial{}, true
		}
		return authzDenial{}, false
	}
	var d authzDenial
	if user := m[1]; user != "" {
		if rest, ok := strings.CutPrefix(user, "system:serviceaccount:"); ok {
			if ns, name, ok := strings.Cut(rest, ":"); ok && ns == podNS {
				d.serviceAccount = name
			} else if ok {
				d.serviceAccount = ns + "/" + name
			}
		} else {
			d.user = user
		}
	}
	d.verb = m[2]
	d.resource = m[3]
	if m[4] != "" {
		d.resource += "." + m[4]
	}
	switch {
	case m[5] != "":
		d.scope = "namespace/" + m[5]
	case m[6] != "":
		d.scope = "cluster"
	}
	return d, true
}

// authzSet accumulates the distinct refusals merged into one cluster.
type authzSet struct {
	serviceAccount, user, verb, resource, scope map[string]bool
}

func (s *authzSet) add(d authzDenial) {
	put := func(m *map[string]bool, v string) {
		if v == "" {
			return
		}
		if *m == nil {
			*m = map[string]bool{}
		}
		(*m)[v] = true
	}
	put(&s.serviceAccount, d.serviceAccount)
	put(&s.user, d.user)
	put(&s.verb, d.verb)
	put(&s.resource, d.resource)
	put(&s.scope, d.scope)
}

// noteAuthz parses one line into *set, allocating it on the first
// refusal.
func noteAuthz(set **authzSet, text, podNS string) {
	d, ok := parseAuthz(text, podNS)
	if !ok {
		return
	}
	if *set == nil {
		*set = &authzSet{}
	}
	(*set).add(d)
}

// maxAuthzValues bounds each field: one template rarely merges more
// than a couple of distinct refusals, and past that the count is the
// story.
const maxAuthzValues = 3

// fields renders the set in glossary order, each value list sorted.
func (s *authzSet) fields() [][2]string {
	var out [][2]string
	for _, kv := range []struct {
		key string
		set map[string]bool
	}{
		{"service_account", s.serviceAccount},
		{"user", s.user},
		{"verb", s.verb},
		{"resource", s.resource},
		{"api_scope", s.scope},
	} {
		if len(kv.set) == 0 {
			continue
		}
		vals := make([]string, 0, len(kv.set))
		for v := range kv.set {
			vals = append(vals, v)
		}
		sort.Strings(vals)
		val := strings.Join(vals, ",")
		if len(vals) > maxAuthzValues {
			val = strings.Join(vals[:maxAuthzValues], ",") + ",+" + strconv.Itoa(len(vals)-maxAuthzValues) + " more"
		}
		out = append(out, [2]string{kv.key, val})
	}
	return out
}

// reasonAPIForbidden is the log.template reason for a cluster whose
// lines are API authorization failures.
const reasonAPIForbidden = "APIForbidden"
