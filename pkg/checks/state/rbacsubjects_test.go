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

package state_test

// edge.rbac_subject_missing (#901): a binding naming a ServiceAccount
// that does not exist — a warning beside a workload whose
// ServiceAccount nothing binds, info otherwise and only in the sweep.

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// mixup is the healthy fixture with its bindings pointed at a
// ServiceAccount that does not exist: the RoleBinding names api-runner,
// the workload runs as api-sa, and nothing names api-sa.
func mixup(t *testing.T) *cluster {
	t.Helper()
	c := healthy(t)
	c.rb.Subjects[0].Name = "api-runner"
	c.crb = nil
	return c
}

func subjectFindings(lines []string) []string {
	var out []string
	for _, l := range lines {
		if strings.Contains(l, "kind=edge.rbac_subject_missing") {
			out = append(out, l)
		}
	}
	return out
}

func sweepLines(t *testing.T, c *cluster, args ...string) []string {
	t.Helper()
	res := checktest.Run(t, testCommand(c.objects()...), args...)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	lines := strings.Split(strings.TrimSuffix(res.Stdout, "\n"), "\n")
	return lines[:len(lines)-1]
}

func TestEdgesRBACSubjectMissingBesideAnUnboundWorkload(t *testing.T) {
	got := findings(t, mixup(t))
	wantFindings(t, got, []string{
		`kind=edge.rbac_subject_missing severity=warning namespace=prod kind_of_object=RoleBinding name=api-rb reason=SubjectNotFound message="RoleBinding api-rb grants Role/api-role to ServiceAccount api-runner, which does not exist; no binding names api-sa, which this workload runs as — probably the subject the binding meant" workload=Deployment/prod/api service_account=api-runner role_ref=Role/api-role likely_service_account=api-sa`,
	})
	checktest.VerifyContract(t, testCommand(mixup(t).objects()...), "--workload="+wl)
}

// A bound workload's bundle does not list another team's RBAC: with
// --workload the dangling subject is reported only when the target's
// own ServiceAccount is the unbound one.
func TestEdgesRBACSubjectMissingIsSilentForABoundWorkload(t *testing.T) {
	c := healthy(t)
	c.extra = append(c.extra, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "early"},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "not-yet"}},
		RoleRef:    rbacv1.RoleRef{Kind: "Role", Name: "api-role"},
	})
	wantFindings(t, findings(t, c), nil)
}

// A workload on the implicit default ServiceAccount is not half of a
// mixup: unbound default is the nominal state of an API-free pod.
func TestEdgesRBACSubjectMissingIgnoresAnUnboundDefault(t *testing.T) {
	c := mixup(t)
	c.deployment.Spec.Template.Spec.ServiceAccountName = ""
	c.rs.Spec.Template.Spec.ServiceAccountName = ""
	c.podA.Spec.ServiceAccountName = ""
	c.podB.Spec.ServiceAccountName = ""
	c.extra = append(c.extra, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "default"}})
	if got := subjectFindings(findings(t, c)); len(got) != 0 {
		t.Errorf("unbound default must not raise a subject finding:\n%s", strings.Join(got, "\n"))
	}
}

// The ClusterRoleBinding form names the subject's namespace, and the
// token's username form counts as naming the ServiceAccount.
func TestEdgesRBACSubjectMissingClusterRoleBinding(t *testing.T) {
	c := mixup(t)
	c.rb = nil
	c.extra = append(c.extra, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "api-runner-view"},
		Subjects:   []rbacv1.Subject{{Kind: "User", Name: "system:serviceaccount:prod:api-runner"}},
		RoleRef:    rbacv1.RoleRef{Kind: "ClusterRole", Name: "api-cr"},
	})
	wantFindings(t, findings(t, c), []string{
		`kind=edge.rbac_subject_missing severity=warning kind_of_object=ClusterRoleBinding name=api-runner-view reason=SubjectNotFound message="ClusterRoleBinding api-runner-view grants ClusterRole/api-cr to ServiceAccount api-runner, which does not exist; no binding names api-sa, which this workload runs as — probably the subject the binding meant" workload=Deployment/prod/api service_account=api-runner subject_namespace=prod role_ref=ClusterRole/api-cr likely_service_account=api-sa`,
	})
}

// The sweep reports every dangling subject; one beside nothing unbound
// is info. A ClusterRoleBinding subject in a namespace the pass did not
// list is not judged, and the addon manager's bindings are skipped.
func TestEdgesRBACSubjectSweepInfo(t *testing.T) {
	c := healthy(t)
	c.extra = append(c.extra,
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "early"},
			Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "not-yet"}},
			RoleRef:    rbacv1.RoleRef{Kind: "Role", Name: "api-role"},
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "elsewhere"},
			Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Namespace: "other", Name: "ghost"}},
			RoleRef:    rbacv1.RoleRef{Kind: "ClusterRole", Name: "api-cr"},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "managed", Labels: map[string]string{"addonmanager.kubernetes.io/mode": "Reconcile"}},
			Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "addon-off"}},
			RoleRef:    rbacv1.RoleRef{Kind: "Role", Name: "api-role"},
		},
	)
	wantFindings(t, subjectFindings(sweepLines(t, c, "--namespace=prod")), []string{
		`kind=edge.rbac_subject_missing severity=info namespace=prod kind_of_object=RoleBinding name=early reason=SubjectNotFound message="RoleBinding early grants Role/api-role to ServiceAccount prod/not-yet, which does not exist, so the grant reaches nobody (often a binding applied before its ServiceAccount)" service_account=not-yet role_ref=Role/api-role`,
	})
	// With -A every namespace's ServiceAccounts were listed, so the
	// other namespace's ghost is judged too.
	wantFindings(t, subjectFindings(sweepLines(t, c, "-A")), []string{
		`kind=edge.rbac_subject_missing severity=info namespace=prod kind_of_object=RoleBinding name=early reason=SubjectNotFound message="RoleBinding early grants Role/api-role to ServiceAccount prod/not-yet, which does not exist, so the grant reaches nobody (often a binding applied before its ServiceAccount)" service_account=not-yet role_ref=Role/api-role`,
		`kind=edge.rbac_subject_missing severity=info kind_of_object=ClusterRoleBinding name=elsewhere reason=SubjectNotFound message="ClusterRoleBinding elsewhere grants ClusterRole/api-cr to ServiceAccount other/ghost, which does not exist, so the grant reaches nobody (often a binding applied before its ServiceAccount)" service_account=ghost subject_namespace=other role_ref=ClusterRole/api-cr`,
	})
}

// The sweep's warning names the unbound ServiceAccount and who runs as
// it, once per subject rather than once per workload. A workload on
// the implicit default ServiceAccount is not a candidate: nearly every
// namespace has one, unbound.
func TestEdgesRBACSubjectSweepWarning(t *testing.T) {
	c := mixup(t)
	c.extra = append(c.extra, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "plain"},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "plain"}},
		}},
	})
	got := subjectFindings(sweepLines(t, c, "--namespace=prod"))
	wantFindings(t, got, []string{
		`kind=edge.rbac_subject_missing severity=warning namespace=prod kind_of_object=RoleBinding name=api-rb reason=SubjectNotFound message="RoleBinding api-rb grants Role/api-role to ServiceAccount prod/api-runner, which does not exist; no binding names api-sa, which Deployment/api runs as — probably the subject the binding meant" service_account=api-runner role_ref=Role/api-role likely_service_account=api-sa used_by=Deployment/api`,
	})
	checktest.VerifyContract(t, testCommand(c.objects()...), "--namespace=prod")
}

// Under a role that may not list RBAC objects the check cannot claim
// a ServiceAccount is unbound, so it stays silent; the read.unavailable
// records say what was not verified.
func TestEdgesRBACSubjectSilentUnderViewRole(t *testing.T) {
	res := checktest.Run(t, viewRoleCommand(mixup(t).objects()...), "--workload="+wl)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if strings.Contains(res.Stdout, "edge.rbac_subject_missing") {
		t.Errorf("unread bindings must not support a subject finding:\n%s", res.Stdout)
	}
	if !strings.Contains(res.Stdout, "resource=rolebindings.rbac.authorization.k8s.io") {
		t.Errorf("the refused binding List is not recorded:\n%s", res.Stdout)
	}
}
