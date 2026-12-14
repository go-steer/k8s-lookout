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

// #881 (the spec a shell-less agent cannot otherwise read: command and
// args, pull secrets, volumes and mounts, rollout history) and #885
// (fold routine Normal events and healthy neighbors by default, full
// detail behind --verbose).

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"

	// The events section's glossary (count, first_seen, source, …) is
	// composed from `triage events`, which this package does not
	// otherwise link; the contract test below needs it registered.
	_ "github.com/go-steer/k8s-lookout/pkg/checks/events"
)

// TestBrokenWorkloadVerboseGolden pins --verbose as the pre-#885
// rendering: every healthy neighbor listed one per line, no
// radius.healthy summary.
func TestBrokenWorkloadVerboseGolden(t *testing.T) {
	res := checktest.Run(t, testCommand(brokenLogs(), brokenObjects()...), "--workload=Deployment/prod/api", "--verbose")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	checktest.Golden(t, "testdata/bundle-broken-verbose.golden", res.Stdout)
	if strings.Contains(res.Stdout, "kind=radius.healthy") {
		t.Errorf("--verbose must not fold neighbors:\n%s", res.Stdout)
	}
}

// rolloutSecret is the canary planted in the rollout fixture's args
// and env; it must never reach the bundle.
const rolloutSecret = "x9QzBUNDLEargK2pqZ7mW4"

// revRS is one ReplicaSet revision of the rollout fixture's Deployment.
func revRS(rev, name, image string, ready int32, age time.Duration, command ...string) *appsv1.ReplicaSet {
	replicas := int32(0)
	if ready > 0 {
		replicas = ready
	}
	return &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns, Name: name,
			Annotations:       map[string]string{"deployment.kubernetes.io/revision": rev},
			OwnerReferences:   []metav1.OwnerReference{{Kind: "Deployment", Name: "keeper", Controller: ptr(true)}},
			CreationTimestamp: metav1.NewTime(fixedNow.Add(-age)),
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "keeper", Image: image, Command: command}},
			}},
		},
		Status: appsv1.ReplicaSetStatus{Replicas: replicas, ReadyReplicas: ready, AvailableReplicas: ready},
	}
}

// rolloutObjects: Deployment keeper at revision 3, whose new command
// crashes (the bad-rollout eval case), with revision 2 still serving
// and revision 1 long scaled down. The template pulls with vault-pull,
// the default ServiceAccount contributes sa-pull, a Secret is mounted
// as a volume and a ConfigMap as another, and the args carry a
// secret-shaped value and a credential flag.
func rolloutObjects() []runtime.Object {
	podSpec := corev1.PodSpec{
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "vault-pull"}},
		Volumes: []corev1.Volume{
			{Name: "creds", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "vault-creds"}}},
			{Name: "conf", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "keeper-conf"}}}},
		},
		Containers: []corev1.Container{{
			Name:    "keeper",
			Image:   "registry.example.com/keeper:v3",
			Command: []string{"python", "-c", "raise SystemExit(1)"},
			Args:    []string{"--hmac", rolloutSecret, "--db-password=hunter2-" + rolloutSecret, "--log-level=debug"},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "creds", MountPath: "/etc/creds", ReadOnly: true},
				{Name: "conf", MountPath: "/etc/keeper/keeper.yaml", SubPath: "keeper.yaml"},
			},
		}},
	}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "keeper",
			Annotations: map[string]string{"deployment.kubernetes.io/revision": "3"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "keeper"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "keeper"}},
				Spec:       podSpec,
			},
		},
		Status: appsv1.DeploymentStatus{Replicas: 2, ReadyReplicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1},
	}
	rev3 := revRS("3", "keeper-c3", "registry.example.com/keeper:v3", 0, 5*time.Minute, "python", "-c", "raise SystemExit(1)")
	rev3.Spec.Replicas = ptr(int32(1))
	rev3.Spec.Template.Spec.ImagePullSecrets = podSpec.ImagePullSecrets
	rev2 := revRS("2", "keeper-b2", "registry.example.com/keeper:v3", 1, 3*time.Hour)
	rev2.Spec.Template.Spec.ImagePullSecrets = podSpec.ImagePullSecrets
	rev1 := revRS("1", "keeper-a1", "registry.example.com/keeper:v2", 0, 72*time.Hour)

	pod := func(name, rs string, ready bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name,
				Labels:          map[string]string{"app": "keeper"},
				OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: rs, Controller: ptr(true)}}},
			Spec: *podSpec.DeepCopy(),
			Status: corev1.PodStatus{Phase: corev1.PodRunning,
				Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: "keeper", Ready: true}}},
		}
		p.Spec.NodeName = "node-1"
		if !ready {
			p.Status.Conditions[0].Status = corev1.ConditionFalse
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "keeper", RestartCount: 4,
				State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}}}
		}
		return p
	}
	// A co-tenant on the same node that is itself sick: it must stay
	// listed while healthy neighbors fold.
	sick := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "other-0"},
		Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "o", Image: "o"}},
			Volumes: []corev1.Volume{{Name: "conf", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "keeper-conf"}}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	event := func(name, kind, obj, typ, reason, msg string, count int32, ago time.Duration) *corev1.Event {
		return &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Namespace: ns, Name: name},
			InvolvedObject: corev1.ObjectReference{Kind: kind, Namespace: ns, Name: obj},
			Type:           typ, Reason: reason, Message: msg, Count: count,
			Source:         corev1.EventSource{Component: "kubelet"},
			FirstTimestamp: metav1.NewTime(fixedNow.Add(-ago)),
			LastTimestamp:  metav1.NewTime(fixedNow.Add(-ago + 30*time.Second)),
		}
	}
	podName := "keeper-c3-xxxxx"
	return []runtime.Object{
		dep, rev3, rev2, rev1,
		pod(podName, "keeper-c3", false),
		pod("keeper-b2-yyyyy", "keeper-b2", true),
		sick,
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "vault-creds"}, Data: map[string][]byte{"k": []byte(rolloutSecret)}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "vault-pull"}, Type: corev1.SecretTypeDockerConfigJson,
			Data: map[string][]byte{".dockerconfigjson": []byte(`{"auths":{"r":{"password":"` + rolloutSecret + `"}}}`)}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "sa-pull"}, Type: corev1.SecretTypeDockerConfigJson},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "keeper-conf"}, Data: map[string]string{"keeper.yaml": "x"}},
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "default"},
			ImagePullSecrets: []corev1.LocalObjectReference{{Name: "sa-pull"}}},
		node(),
		event("e1", "Deployment", "keeper", corev1.EventTypeNormal, "ScalingReplicaSet", "Scaled up replica set keeper-c3 from 0 to 1", 1, 5*time.Minute),
		event("e2", "Pod", podName, corev1.EventTypeNormal, "Scheduled", "Successfully assigned prod/"+podName+" to node-1", 1, 5*time.Minute),
		event("e3", "Pod", podName, corev1.EventTypeNormal, "Pulled", `Container image "registry.example.com/keeper:v3" already present on machine`, 5, 4*time.Minute),
		event("e4", "Pod", podName, corev1.EventTypeNormal, "Created", "Created container keeper", 5, 4*time.Minute),
		event("e5", "Pod", podName, corev1.EventTypeNormal, "Started", "Started container keeper", 5, 4*time.Minute),
		event("e6", "Pod", podName, corev1.EventTypeWarning, "BackOff", "Back-off restarting failed container keeper", 12, 3*time.Minute),
		event("e7", "ReplicaSet", "keeper-c3", corev1.EventTypeNormal, "SuccessfulCreate", "Created pod: "+podName, 1, 5*time.Minute),
	}
}

func rolloutLogs() *fakeLogs {
	return &fakeLogs{streams: map[string]string{
		"prod/keeper-c3-xxxxx/keeper": "",
		"prod/keeper-b2-yyyyy/keeper": "",
	}}
}

// TestRolloutGolden pins the whole default rendering of the rollout
// fixture: the spec's command/args/mounts and pod template, the
// revision history in delta, folded Normal events, and the radius
// relations with healthy neighbors folded.
func TestRolloutGolden(t *testing.T) {
	res := checktest.Run(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	checktest.Golden(t, "testdata/bundle-rollout.golden", res.Stdout)
}

func TestRolloutVerboseGolden(t *testing.T) {
	res := checktest.Run(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper", "--verbose")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	checktest.Golden(t, "testdata/bundle-rollout-verbose.golden", res.Stdout)
}

// TestSpecCarriesCommandArgsAndReferences is #881's spec half, asserted
// independently of the golden bytes.
func TestSpecCarriesCommandArgsAndReferences(t *testing.T) {
	res := checktest.Run(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	for _, want := range []string{
		// The fault IS the command change: it must be readable.
		`command="python -c \"raise SystemExit(1)\""`,
		// Masked by the flag name, and by the value's shape alone.
		`--db-password=[REDACTED]`,
		`--hmac [REDACTED]`,
		`--log-level=debug`,
		// Pull secret and volumes on the pod-template line, mounts on
		// the container.
		`kind=spec.pod_template`,
		`image_pull_secrets=vault-pull`,
		`volumes=creds:secret/vault-creds,conf:configMap/keeper-conf`,
		`mounts=creds:/etc/creds:ro,conf/keeper.yaml:/etc/keeper/keeper.yaml`,
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("bundle spec missing %q:\n%s", want, res.Stdout)
		}
	}
	if strings.Contains(res.Stdout, rolloutSecret) {
		t.Fatalf("SECRET LEAK: the args canary reached the bundle:\n%s", res.Stdout)
	}
}

// TestRevisionHistory is the rollback question in one read: the
// current revision, the one a rollback restores (and its image), and
// what changed between them — field names, never values.
func TestRevisionHistory(t *testing.T) {
	res := checktest.Run(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	var revs []string
	for _, l := range strings.Split(res.Stdout, "\n") {
		if strings.Contains(l, "kind=rollout.revision") {
			revs = append(revs, l)
		}
	}
	if len(revs) != 3 {
		t.Fatalf("want 3 rollout.revision lines (newest first), got %d:\n%s", len(revs), res.Stdout)
	}
	for i, want := range []string{
		"name=keeper-c3 section=delta revision=3 current=true images=registry.example.com/keeper:v3 desired=1 ready=0 age=5m changed=keeper:command",
		"name=keeper-b2 section=delta revision=2 images=registry.example.com/keeper:v3 desired=1 ready=1 age=3h changed=image_pull_secrets,keeper:image",
		"name=keeper-a1 section=delta revision=1 images=registry.example.com/keeper:v2 desired=0 ready=0 age=3d",
	} {
		if !strings.Contains(revs[i], want) {
			t.Errorf("revision line %d = %s\nwant it to contain %s", i, revs[i], want)
		}
	}
	if strings.Contains(strings.Join(revs, "\n"), "SystemExit") {
		t.Errorf("changed= must name fields, never carry values:\n%s", strings.Join(revs, "\n"))
	}
}

// A rollout that changes only fields no dedicated renderer picks still
// says so (#918): changed= names them by their field names, after the
// rendered ones, and the pod-template-hash label every ReplicaSet gets
// is not a change.
func TestRevisionHistoryNamesUnrenderedFields(t *testing.T) {
	objs := rolloutObjects()
	for _, o := range objs {
		rs, ok := o.(*appsv1.ReplicaSet)
		if !ok {
			continue
		}
		rs.Spec.Template.Labels = map[string]string{"app": "keeper", "pod-template-hash": rs.Name}
		if rs.Name == "keeper-c3" {
			rs.Spec.Template.Annotations = map[string]string{"kubectl.kubernetes.io/restartedAt": "2026-12-11T10:00:00Z"}
			rs.Spec.Template.Spec.DNSPolicy = corev1.DNSDefault
			rs.Spec.Template.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{RunAsNonRoot: ptr(true)}
		}
	}
	res := checktest.Run(t, testCommand(rolloutLogs(), objs...), "--workload=Deployment/prod/keeper")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	for _, want := range []string{
		"name=keeper-c3 section=delta revision=3 current=true images=registry.example.com/keeper:v3 desired=1 ready=0 age=5m changed=keeper:command,annotations,dnsPolicy,keeper:securityContext\n",
		"name=keeper-b2 section=delta revision=2 images=registry.example.com/keeper:v3 desired=1 ready=1 age=3h changed=image_pull_secrets,keeper:image\n",
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("missing %q in:\n%s", want, res.Stdout)
		}
	}
	for _, l := range strings.Split(res.Stdout, "\n") {
		if strings.Contains(l, "kind=rollout.revision") && (strings.Contains(l, "Default") || strings.Contains(l, "2026-12-11T10")) {
			t.Errorf("changed= must name fields, never carry values: %s", l)
		}
	}
}

// TestRadiusRelationsAndFold: the imagePullSecrets (the pod spec's and
// the ServiceAccount's) are radius neighbors with via=, and so are the
// volume-mounted Secret and ConfigMap — in --verbose. By default the
// healthy ones fold, the sick co-tenant stays listed, and the
// crash-looping revision's ReplicaSet — the target's own object, a
// rollout.revision line in delta — is left out (#911).
func TestRadiusRelationsAndFold(t *testing.T) {
	verbose := checktest.Run(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper", "--verbose")
	if verbose.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", verbose.Code, verbose.Stderr)
	}
	for _, want := range []string{
		"kind_of_object=Secret name=vault-pull section=radius relation=downstream hop=1 via=imagePullSecret",
		"kind_of_object=Secret name=sa-pull section=radius relation=downstream hop=1 via=imagePullSecret service_account=default",
		"kind_of_object=Secret name=vault-creds section=radius relation=downstream hop=1 via=volume",
		"kind_of_object=ConfigMap name=keeper-conf section=radius relation=downstream hop=1 via=volume",
		"kind_of_object=Node name=node-1 section=radius",
	} {
		if !strings.Contains(verbose.Stdout, want) {
			t.Errorf("--verbose radius missing %q:\n%s", want, verbose.Stdout)
		}
	}

	def := checktest.Run(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper")
	if def.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", def.Code, def.Stderr)
	}
	for _, want := range []string{
		"kind=radius.neighbor severity=info namespace=prod kind_of_object=Pod name=other-0", // Pending: listed
		"kind=rollout.revision severity=info namespace=prod kind_of_object=ReplicaSet name=keeper-c3",
		"kind=radius.healthy",
	} {
		if !strings.Contains(def.Stdout, want) {
			t.Errorf("default radius missing %q:\n%s", want, def.Stdout)
		}
	}
	for _, folded := range []string{
		"kind_of_object=Node name=node-1 section=radius",
		"kind_of_object=Secret name=vault-pull section=radius",
		"kind_of_object=ReplicaSet name=keeper-c3 section=radius",
	} {
		if strings.Contains(def.Stdout, folded) {
			t.Errorf("healthy neighbor %q should fold by default:\n%s", folded, def.Stdout)
		}
	}
}

// TestNormalEventsFold: routine Normal events fold per object; the
// rollout-relevant ScalingReplicaSet stays expanded, the kubelet's
// CrashLoopBackOff warning is left to the delta section's
// pod.crashloop (#911), and --verbose restores one event.normal per
// family and every warning.
func TestNormalEventsFold(t *testing.T) {
	def := checktest.Run(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper")
	if def.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", def.Code, def.Stderr)
	}
	for _, want := range []string{
		"kind=event.normal severity=info namespace=prod kind_of_object=Deployment name=keeper reason=ScalingReplicaSet",
		"kind=pod.crashloop severity=critical namespace=prod kind_of_object=Pod name=keeper-c3-xxxxx reason=CrashLoopBackOff",
		"kind=event.normal_summary severity=info namespace=prod kind_of_object=Pod name=keeper-c3-xxxxx section=events count=16 reasons=Created,Pulled,Scheduled,Started",
	} {
		if !strings.Contains(def.Stdout, want) {
			t.Errorf("default events missing %q:\n%s", want, def.Stdout)
		}
	}
	if strings.Contains(def.Stdout, "reason=Scheduled") {
		t.Errorf("routine Normal events should fold by default:\n%s", def.Stdout)
	}
	// The Deployment's own ReplicaSet creating its pod is what
	// ScalingReplicaSet and rollout.revision already say (#911).
	if strings.Contains(def.Stdout, "kind_of_object=ReplicaSet name=keeper-c3 section=events") {
		t.Errorf("the owned ReplicaSet's SuccessfulCreate should be left out by default:\n%s", def.Stdout)
	}
	if strings.Contains(def.Stdout, "kind=event.warning") {
		t.Errorf("the BackOff warning pod.crashloop explains should be left out by default:\n%s", def.Stdout)
	}

	verbose := checktest.Run(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper", "--verbose")
	if strings.Contains(verbose.Stdout, "kind=event.normal_summary") || !strings.Contains(verbose.Stdout, "reason=Scheduled") ||
		!strings.Contains(verbose.Stdout, "kind=event.warning severity=warning namespace=prod kind_of_object=Pod name=keeper-c3-xxxxx reason=CrashLoopBackOff") {
		t.Errorf("--verbose must render one event.normal per family and every warning:\n%s", verbose.Stdout)
	}
}

func TestRolloutVerifyContract(t *testing.T) {
	checktest.VerifyContract(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper")
	checktest.VerifyContract(t, testCommand(rolloutLogs(), rolloutObjects()...), "--workload=Deployment/prod/keeper", "--verbose")
}
