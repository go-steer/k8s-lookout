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

package bundle_test

// ServiceAccount authz evidence in the bundle (#901): the spec carries
// what the pods' ServiceAccount is bound to, the edges section names a
// binding whose subject does not exist when the target's own
// ServiceAccount is unbound, and the logs section parses the API
// server's refusal into fields that line up with both.

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const authzNS = "reports"

// authzWorkload is a Deployment running as sa ("" = unset), with one
// running, crash-looping pod.
func authzWorkload(sa string) []runtime.Object {
	labels := map[string]string{"app": "scheduler"}
	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: labels},
		Spec: corev1.PodSpec{
			ServiceAccountName: sa,
			Containers:         []corev1.Container{{Name: "app", Image: "registry.example.com/scheduler:v1"}},
		},
	}
	podSA := sa
	if podSA == "" {
		podSA = "default"
	}
	podSpec := tmpl.Spec
	podSpec.ServiceAccountName = podSA
	podSpec.NodeName = "node-1"
	return []runtime.Object{
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: authzNS, Name: "scheduler"},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr(int32(1)),
				Selector: &metav1.LabelSelector{MatchLabels: labels},
				Template: tmpl,
			},
			Status: appsv1.DeploymentStatus{Replicas: 1, UpdatedReplicas: 1},
		},
		&appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: authzNS, Name: "scheduler-" + hash,
				OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "scheduler"}},
			},
			Spec: appsv1.ReplicaSetSpec{Template: tmpl},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: authzNS, Name: "scheduler-" + hash + "-aaaaa",
				Labels:          map[string]string{"app": "scheduler", "pod-template-hash": hash},
				OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "scheduler-" + hash}},
			},
			Spec: podSpec,
			Status: corev1.PodStatus{
				Phase:     corev1.PodRunning,
				StartTime: ptr(metav1.Time{Time: fixedNow.Add(-time.Hour)}),
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "app", RestartCount: 6,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				}},
			},
		},
		node(),
	}
}

func sa(name string) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: authzNS, Name: name}}
}

func roleBinding(name, subjectKind, subject, roleKind, role string) *rbacv1.RoleBinding {
	s := rbacv1.Subject{Kind: subjectKind, Name: subject}
	if subjectKind == rbacv1.ServiceAccountKind {
		s.Namespace = authzNS
	}
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Namespace: authzNS, Name: name},
		Subjects:   []rbacv1.Subject{s},
		RoleRef:    rbacv1.RoleRef{Kind: roleKind, Name: role},
	}
}

func role(name string) *rbacv1.Role {
	return &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: authzNS, Name: name}}
}

func authzLogs() *fakeLogs {
	return &fakeLogs{streams: map[string]string{
		authzNS + "/scheduler-" + hash + "-aaaaa/app": strings.Join([]string{
			`2026-07-01T08:00:00.000000000Z starting report scheduler`,
			`2026-07-01T08:00:01.000000000Z failed to load schedules: configmaps is forbidden: User "system:serviceaccount:reports:scheduler" cannot list resource "configmaps" in API group "" in the namespace "reports"`,
			`2026-07-01T08:00:31.000000000Z failed to load schedules: configmaps is forbidden: User "system:serviceaccount:reports:scheduler" cannot list resource "configmaps" in API group "" in the namespace "reports"`,
		}, "\n") + "\n",
	}}
}

// mixupObjects is the class #901 was filed for: the RoleBinding names
// a ServiceAccount that does not exist, and the one the workload runs
// as is bound to nothing.
func mixupObjects() []runtime.Object {
	return append(authzWorkload("scheduler"),
		sa("scheduler"),
		role("schedule-reader"),
		roleBinding("schedule-reader", rbacv1.ServiceAccountKind, "report-runner", "Role", "schedule-reader"),
	)
}

func lineWith(t *testing.T, stdout string, parts ...string) string {
	t.Helper()
	for _, l := range strings.Split(stdout, "\n") {
		ok := true
		for _, p := range parts {
			if !strings.Contains(l, p) {
				ok = false
				break
			}
		}
		if ok {
			return l
		}
	}
	t.Fatalf("no line with %q in:\n%s", parts, stdout)
	return ""
}

func TestAuthzMixupGolden(t *testing.T) {
	res := checktest.Run(t, testCommand(authzLogs(), mixupObjects()...), "--workload=Deployment/reports/scheduler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	checktest.Golden(t, "testdata/bundle-authz.golden", res.Stdout)

	// The three halves of the diagnosis, each in its own section and
	// all naming the same ServiceAccount.
	tpl := lineWith(t, res.Stdout, "kind=spec.pod_template")
	if !strings.Contains(tpl, "service_account=scheduler sa_grants=none") {
		t.Errorf("pod template does not say the ServiceAccount is unbound: %s", tpl)
	}
	edge := lineWith(t, res.Stdout, "kind=edge.rbac_subject_missing")
	for _, want := range []string{"severity=warning", "kind_of_object=RoleBinding", "name=schedule-reader", "service_account=report-runner", "role_ref=Role/schedule-reader", "likely_service_account=scheduler"} {
		if !strings.Contains(edge, want) {
			t.Errorf("subject finding missing %q: %s", want, edge)
		}
	}
	log := lineWith(t, res.Stdout, "section=logs", "reason=APIForbidden")
	for _, want := range []string{"severity=warning", "service_account=scheduler", "verb=list", "resource=configmaps", "api_scope=namespace/reports", "count=2"} {
		if !strings.Contains(log, want) {
			t.Errorf("log refusal missing %q: %s", want, log)
		}
	}
}

func TestAuthzVerifyContract(t *testing.T) {
	checktest.VerifyContract(t, testCommand(authzLogs(), mixupObjects()...), "--workload=Deployment/reports/scheduler")
}

func TestSpecListsTheServiceAccountsGrants(t *testing.T) {
	objs := append(authzWorkload("scheduler"),
		sa("scheduler"),
		role("schedule-reader"),
		roleBinding("schedule-reader", rbacv1.ServiceAccountKind, "scheduler", "Role", "schedule-reader"),
		// The token's username form names it as directly.
		roleBinding("by-username", rbacv1.UserKind, "system:serviceaccount:reports:scheduler", "Role", "gone"),
		// A namespace-wide group grant the operators made is kept; the
		// bootstrap discovery grant every cluster has is not.
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "all-sa-view"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, Name: "system:serviceaccounts:reports"}},
			RoleRef:    rbacv1.RoleRef{Kind: "ClusterRole", Name: "view"},
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "system:service-account-issuer-discovery"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, Name: "system:serviceaccounts"}},
			RoleRef:    rbacv1.RoleRef{Kind: "ClusterRole", Name: "system:service-account-issuer-discovery"},
		},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "view"}},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "system:service-account-issuer-discovery"}},
		// A binding for somebody else is not this workload's.
		roleBinding("other", rbacv1.ServiceAccountKind, "other", "Role", "schedule-reader"),
		sa("other"),
	)
	res := checktest.Run(t, testCommand(authzLogs(), objs...), "--workload=Deployment/reports/scheduler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	tpl := lineWith(t, res.Stdout, "kind=spec.pod_template")
	want := "sa_grants=RoleBinding/by-username->Role/gone(missing),RoleBinding/schedule-reader->Role/schedule-reader,ClusterRoleBinding/all-sa-view->ClusterRole/view(group)"
	if !strings.Contains(tpl, want) {
		t.Errorf("pod template grants:\n got: %s\nwant: %s", tpl, want)
	}
	if strings.Contains(res.Stdout, "edge.rbac_subject_missing") {
		t.Errorf("a bound ServiceAccount must not raise a subject finding:\n%s", res.Stdout)
	}
}

func TestSpecSaysTheServiceAccountIsMissing(t *testing.T) {
	res := checktest.Run(t, testCommand(authzLogs(), authzWorkload("scheduler")...), "--workload=Deployment/reports/scheduler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	tpl := lineWith(t, res.Stdout, "kind=spec.pod_template")
	if !strings.Contains(tpl, "sa_grants=none sa_missing=true") {
		t.Errorf("pod template does not say the ServiceAccount is missing: %s", tpl)
	}
}

// The implicit default ServiceAccount, bound to nothing, is every
// pod's nominal state and adds nothing to the spec.
func TestUnboundDefaultServiceAccountAddsNothing(t *testing.T) {
	objs := append(authzWorkload(""), sa("default"))
	res := checktest.Run(t, testCommand(authzLogs(), objs...), "--workload=Deployment/reports/scheduler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stdout)
	}
	if strings.Contains(res.Stdout, "sa_grants") || strings.Contains(res.Stdout, "kind=spec.pod_template") {
		t.Errorf("unbound default ServiceAccount must not add grants:\n%s", res.Stdout)
	}
}

// An API refusal naming the implicit default ServiceAccount is the
// moment its grants matter: the spec then says it runs as default and
// that nothing binds it, on a pod_template line of its own. (The test
// above proves a refusal naming another ServiceAccount does not.)
func TestRefusedDefaultServiceAccountShowsItsGrants(t *testing.T) {
	objs := append(authzWorkload(""), sa("default"))
	logs := &fakeLogs{streams: map[string]string{
		authzNS + "/scheduler-" + hash + "-aaaaa/app": `2026-07-01T08:00:01.000000000Z configmaps is forbidden: User "system:serviceaccount:reports:default" cannot list resource "configmaps" in API group "" in the namespace "reports"` + "\n",
	}}
	res := checktest.Run(t, testCommand(logs, objs...), "--workload=Deployment/reports/scheduler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	tpl := lineWith(t, res.Stdout, "kind=spec.pod_template")
	if !strings.Contains(tpl, "section=spec service_account=default sa_grants=none") {
		t.Errorf("refused default ServiceAccount does not show its grants: %s", tpl)
	}
	if log := lineWith(t, res.Stdout, "reason=APIForbidden"); !strings.Contains(log, "service_account=default") {
		t.Errorf("refusal does not name default: %s", log)
	}
	checktest.VerifyContract(t, testCommand(logs, objs...), "--workload=Deployment/reports/scheduler")
}

// default gains the fields once something binds it, on a pod_template
// line of its own when the template set nothing else.
func TestBoundDefaultServiceAccountIsShown(t *testing.T) {
	objs := append(authzWorkload(""), sa("default"), role("r"),
		roleBinding("default-r", rbacv1.ServiceAccountKind, "default", "Role", "r"))
	res := checktest.Run(t, testCommand(authzLogs(), objs...), "--workload=Deployment/reports/scheduler")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	tpl := lineWith(t, res.Stdout, "kind=spec.pod_template")
	if !strings.Contains(tpl, "service_account=default sa_grants=RoleBinding/default-r->Role/r") {
		t.Errorf("bound default ServiceAccount not shown: %s", tpl)
	}
}

// A CronJob's template is not split out by the spec renderer, so the
// grants get a pod_template finding of their own.
func TestCronJobGetsAPodTemplateForItsGrants(t *testing.T) {
	cj := &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{Namespace: authzNS, Name: "nightly"},
		Spec: batchv1.CronJobSpec{
			Schedule: "0 2 * * *",
			JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{ServiceAccountName: "nightly", Containers: []corev1.Container{{Name: "job", Image: "x"}}},
			}}},
		},
	}
	res := checktest.Run(t, testCommand(&fakeLogs{}, cj, sa("nightly")), "--workload=CronJob/reports/nightly")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	tpl := lineWith(t, res.Stdout, "kind=spec.pod_template")
	if !strings.Contains(tpl, "kind_of_object=CronJob name=nightly section=spec service_account=nightly sa_grants=none") {
		t.Errorf("CronJob grants: %s", tpl)
	}
}

// A binding List the caller did not read makes the answer unknown,
// never none, and the head says what was skipped.
func TestGrantsUnknownWhenBindingsUnread(t *testing.T) {
	res := checktest.Run(t, testCommand(authzLogs(), mixupObjects()...), "--workload=Deployment/reports/scheduler", "--lists=all,-rolebindings")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if tpl := lineWith(t, res.Stdout, "kind=spec.pod_template"); !strings.Contains(tpl, "sa_grants=unknown") {
		t.Errorf("unread bindings must read unknown: %s", tpl)
	}
	if head := lineWith(t, res.Stdout, "kind=bundle.target"); !strings.Contains(head, "skipped=rolebindings") {
		t.Errorf("head does not name the skipped list: %s", head)
	}
	if strings.Contains(res.Stdout, "edge.rbac_subject_missing") {
		t.Errorf("an unread binding List cannot support a no-bindings claim:\n%s", res.Stdout)
	}
}
