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

package checks_test

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/go-steer/k8s-lookout/pkg/checks"
)

const completeCanary = "q7RmCOMPLETEspecZ3wK8vB2"

// specValue renders obj's findings and returns its spec= value.
func specValue(t *testing.T, kind string, obj any) string {
	t.Helper()
	fs, err := checks.CompactSpecFindings(time.Time{}, kind, "prod", "x", obj)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fs {
		if f.Kind != "spec.resource" {
			continue
		}
		for _, d := range f.Details {
			if d.Key == "spec" {
				return d.Value
			}
		}
	}
	t.Fatalf("no spec= on the head:\n%s", renderLines(t, fs))
	return ""
}

// defaultedPodSpec is a pod template as the API server stores it: every
// field defaulting writes, plus whatever the test sets.
func defaultedPodSpec() corev1.PodSpec {
	grace := int64(30)
	return corev1.PodSpec{
		RestartPolicy:                 corev1.RestartPolicyAlways,
		DNSPolicy:                     corev1.DNSClusterFirst,
		SchedulerName:                 "default-scheduler",
		TerminationGracePeriodSeconds: &grace,
		EnableServiceLinks:            ptrTo(true),
		SecurityContext:               &corev1.PodSecurityContext{},
		Containers: []corev1.Container{{
			Name: "api", Image: "registry.example.com/api:v2",
			ImagePullPolicy:          corev1.PullIfNotPresent,
			TerminationMessagePath:   "/dev/termination-log",
			TerminationMessagePolicy: corev1.TerminationMessageReadFile,
			Ports:                    []corev1.ContainerPort{{Name: "http", ContainerPort: 8080, Protocol: corev1.ProtocolTCP}},
			ReadinessProbe: &corev1.Probe{
				ProbeHandler:   corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromString("http"), Scheme: corev1.URISchemeHTTP}},
				TimeoutSeconds: 1, PeriodSeconds: 10, SuccessThreshold: 1, FailureThreshold: 3,
			},
			Env: []corev1.EnvVar{
				{Name: "DB_PASSWORD", Value: completeCanary},
				{Name: "POD_IP", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "status.podIP"}}},
			},
		}},
	}
}

func deploymentWith(ps corev1.PodSpec) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "x"},
		Spec: appsv1.DeploymentSpec{
			Replicas:                ptrTo(int32(2)),
			RevisionHistoryLimit:    ptrTo(int32(10)),
			ProgressDeadlineSeconds: ptrTo(int32(600)),
			Selector:                &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: ptrTo(intstr.FromString("25%")), MaxUnavailable: ptrTo(intstr.FromString("25%"))}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}}, Spec: ps},
		},
	}
}

// Every default the API server writes is left out; what the object
// sets is all there, secrets masked.
func TestCompleteSpecDropsDefaultsKeepsWhatIsSet(t *testing.T) {
	got := specValue(t, "Deployment", deploymentWith(defaultedPodSpec()))
	for _, def := range []string{
		"revisionHistoryLimit", "progressDeadlineSeconds", "strategy", "restartPolicy", "dnsPolicy",
		"schedulerName", "terminationGracePeriodSeconds", "enableServiceLinks", "securityContext",
		"imagePullPolicy", "terminationMessage", "protocol", "timeoutSeconds", "periodSeconds",
		"successThreshold", "failureThreshold", "scheme", "apiVersion",
	} {
		if strings.Contains(got, def) {
			t.Errorf("default %s in spec=: %s", def, got)
		}
	}
	for _, want := range []string{
		"spec.replicas=2", "spec.selector.matchLabels.app=api", "spec.template.metadata.labels.app=api",
		"spec.template.spec.containers[0].image=registry.example.com/api:v2",
		"spec.template.spec.containers[0].ports[0].containerPort=8080",
		"spec.template.spec.containers[0].readinessProbe.httpGet.path=/readyz",
		"spec.template.spec.containers[0].env[0].value=[REDACTED]",
		"spec.template.spec.containers[0].env[1].valueFrom.fieldRef.fieldPath=status.podIP",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("spec= lacks %s: %s", want, got)
		}
	}
	if strings.Contains(got, completeCanary) {
		t.Errorf("a secret value reached spec=: %s", got)
	}
}

// The held-out faults #918 came from, each a field no dedicated
// renderer picked: every one is now on the head.
func TestCompleteSpecShowsTheFieldsThatHid(t *testing.T) {
	t.Run("dnsPolicy Default", func(t *testing.T) {
		ps := defaultedPodSpec()
		ps.DNSPolicy = corev1.DNSDefault
		if got := specValue(t, "Deployment", deploymentWith(ps)); !strings.Contains(got, "spec.template.spec.dnsPolicy=Default") {
			t.Errorf("dnsPolicy=Default missing: %s", got)
		}
	})
	t.Run("memory limit in milli-units", func(t *testing.T) {
		ps := defaultedPodSpec()
		ps.Containers[0].Resources.Limits = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("512m")}
		if got := specValue(t, "Deployment", deploymentWith(ps)); !strings.Contains(got, "resources.limits.memory=512m") {
			t.Errorf("memory=512m missing: %s", got)
		}
	})
	t.Run("paused Deployment", func(t *testing.T) {
		d := deploymentWith(defaultedPodSpec())
		d.Spec.Paused = true
		if got := specValue(t, "Deployment", d); !strings.Contains(got, "spec.paused=true") {
			t.Errorf("paused missing: %s", got)
		}
	})
	t.Run("configMap volume items", func(t *testing.T) {
		ps := defaultedPodSpec()
		ps.Volumes = []corev1.Volume{{Name: "migrations", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "loyalty-migrations"},
			DefaultMode:          ptrTo(int32(420)),
			Items:                []corev1.KeyToPath{{Key: "0041.sql", Path: "0041.sql"}},
		}}}}
		got := specValue(t, "Deployment", deploymentWith(ps))
		if !strings.Contains(got, "configMap.items[0].key=0041.sql") || strings.Contains(got, "defaultMode") {
			t.Errorf("items missing or defaultMode kept: %s", got)
		}
	})
	t.Run("StatefulSet OrderedReady is kept though it is the default", func(t *testing.T) {
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "x"},
			Spec: appsv1.StatefulSetSpec{
				Replicas: ptrTo(int32(3)), ServiceName: "x", RevisionHistoryLimit: ptrTo(int32(10)),
				PodManagementPolicy: appsv1.OrderedReadyPodManagement,
				UpdateStrategy: appsv1.StatefulSetUpdateStrategy{Type: appsv1.RollingUpdateStatefulSetStrategyType,
					RollingUpdate: &appsv1.RollingUpdateStatefulSetStrategy{Partition: ptrTo(int32(0))}},
				PersistentVolumeClaimRetentionPolicy: &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
					WhenDeleted: appsv1.RetainPersistentVolumeClaimRetentionPolicyType, WhenScaled: appsv1.RetainPersistentVolumeClaimRetentionPolicyType},
				Template: corev1.PodTemplateSpec{Spec: defaultedPodSpec()},
			},
		}
		got := specValue(t, "StatefulSet", sts)
		if !strings.Contains(got, "spec.podManagementPolicy=OrderedReady") {
			t.Errorf("podManagementPolicy missing: %s", got)
		}
		for _, def := range []string{"updateStrategy", "persistentVolumeClaimRetentionPolicy", "revisionHistoryLimit"} {
			if strings.Contains(got, def) {
				t.Errorf("default %s in spec=: %s", def, got)
			}
		}
	})
	t.Run("Job backoffLimitPerIndex", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "x"}, Spec: jobSpec()}
		job.Spec.BackoffLimitPerIndex = ptrTo(int32(1))
		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
		if got := specValue(t, "Job", job); !strings.Contains(got, "spec.backoffLimitPerIndex=1") {
			t.Errorf("backoffLimitPerIndex missing: %s", got)
		}
	})
}

// A Pod's own spec drops what admission adds to every pod: the
// projected token volume and its mount, the 300s tolerations.
func TestCompleteSpecPodDropsAdmissionDefaults(t *testing.T) {
	ps := defaultedPodSpec()
	ps.Volumes = []corev1.Volume{{Name: "kube-api-access-x7k2p", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
		DefaultMode: ptrTo(int32(420)),
		Sources:     []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}},
	}}}}
	ps.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "kube-api-access-x7k2p", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true}}
	ps.Tolerations = []corev1.Toleration{
		{Key: "node.kubernetes.io/not-ready", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: int64Ptr(300)},
		{Key: "node.kubernetes.io/unreachable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: int64Ptr(300)},
	}
	ps.ServiceAccountName, ps.DeprecatedServiceAccount = "api", "api"
	ps.NodeName = "node-1"
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "x"}, Spec: ps}
	got := specValue(t, "Pod", pod)
	for _, gone := range []string{"kube-api-access", "tolerations", "spec.serviceAccount="} {
		if strings.Contains(got, gone) {
			t.Errorf("%s in spec=: %s", gone, got)
		}
	}
	for _, want := range []string{"spec.nodeName=node-1", "spec.serviceAccountName=api"} {
		if !strings.Contains(got, want) {
			t.Errorf("spec= lacks %s: %s", want, got)
		}
	}
}

// imagePullPolicy is a default only when it is the one the API server
// would pick for that image reference.
func TestCompleteSpecPullPolicy(t *testing.T) {
	for _, tc := range []struct {
		image  string
		policy corev1.PullPolicy
		shown  bool
	}{
		{"registry.example.com/api:v2", corev1.PullIfNotPresent, false},
		{"registry.example.com/api:v2", corev1.PullAlways, true},
		{"registry.example.com/api", corev1.PullAlways, false},
		{"registry.example.com/api:latest", corev1.PullAlways, false},
		{"registry.example.com:5000/api", corev1.PullAlways, false},
		{"registry.example.com:5000/api", corev1.PullIfNotPresent, true},
		{"registry.example.com/api@sha256:" + strings.Repeat("a", 64), corev1.PullIfNotPresent, false},
	} {
		ps := defaultedPodSpec()
		ps.Containers[0].Image, ps.Containers[0].ImagePullPolicy = tc.image, tc.policy
		got := specValue(t, "Deployment", deploymentWith(ps))
		if shown := strings.Contains(got, "imagePullPolicy"); shown != tc.shown {
			t.Errorf("%s with %s: shown=%v, want %v: %s", tc.image, tc.policy, shown, tc.shown, got)
		}
	}
}

// A Service drops its allocation defaults and a targetPort equal to
// its port; a named targetPort stays.
func TestCompleteSpecService(t *testing.T) {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "x"},
		Spec: corev1.ServiceSpec{
			Type: corev1.ServiceTypeClusterIP, ClusterIP: "10.0.0.7", ClusterIPs: []string{"10.0.0.7"},
			SessionAffinity: corev1.ServiceAffinityNone, IPFamilies: []corev1.IPFamily{corev1.IPv4Protocol},
			IPFamilyPolicy:        ptrTo(corev1.IPFamilyPolicySingleStack),
			InternalTrafficPolicy: ptrTo(corev1.ServiceInternalTrafficPolicyCluster),
			Selector:              map[string]string{"app": "api"},
			Ports: []corev1.ServicePort{
				{Name: "http", Port: 80, TargetPort: intstr.FromInt32(80), Protocol: corev1.ProtocolTCP},
				{Name: "https", Port: 443, TargetPort: intstr.FromString("tls"), Protocol: corev1.ProtocolTCP},
			},
		},
	}
	got := specValue(t, "Service", svc)
	want := "spec.clusterIP=10.0.0.7 spec.ports[0].name=http spec.ports[0].port=80 spec.ports[1].name=https spec.ports[1].port=443 spec.ports[1].targetPort=tls spec.selector.app=api"
	if got != want {
		t.Errorf("spec=\n got: %s\nwant: %s", got, want)
	}
}

// headDetail renders obj's findings and returns detail key of the
// first finding of kind fkind ("" when absent).
func headDetail(t *testing.T, kind, fkind, key string, obj any) string {
	t.Helper()
	fs, err := checks.CompactSpecFindings(time.Time{}, kind, "prod", "x", obj)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fs {
		if f.Kind != fkind {
			continue
		}
		for _, d := range f.Details {
			if d.Key == key {
				return d.Value
			}
		}
	}
	return ""
}

// status= is the complete status: an indexed Job's failed indexes, a
// container's last state and restart count — without the container
// status's repeated volumeMounts or its uid/gid.
func TestCompleteStatus(t *testing.T) {
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "x"},
		Spec:       batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: defaultedPodSpec()}},
		Status:     batchv1.JobStatus{Failed: 2, Succeeded: 3, CompletedIndexes: "0-2", FailedIndexes: ptrTo("3,4")},
	}
	st := headDetail(t, "Job", "spec.resource", "status", job)
	for _, want := range []string{"status.completedIndexes=0-2", "status.failedIndexes=3,4", "status.failed=2"} {
		if !strings.Contains(st, want) {
			t.Errorf("Job status= lacks %s: %s", want, st)
		}
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "x"},
		Spec:       defaultedPodSpec(),
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: "10.0.0.7", PodIPs: []corev1.PodIP{{IP: "10.0.0.7"}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "api", RestartCount: 4,
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}},
				VolumeMounts:         []corev1.VolumeMountStatus{{Name: "data", MountPath: "/data"}},
				User:                 &corev1.ContainerUser{Linux: &corev1.LinuxContainerUser{UID: 1000, GID: 1000}},
			}},
		},
	}
	st = headDetail(t, "Pod", "spec.resource", "status", pod)
	for _, want := range []string{"status.containerStatuses[0].restartCount=4", "status.containerStatuses[0].lastState.terminated.reason=OOMKilled", "status.podIP=10.0.0.7"} {
		if !strings.Contains(st, want) {
			t.Errorf("Pod status= lacks %s: %s", want, st)
		}
	}
	for _, gone := range []string{"volumeMounts", "user.", "podIPs"} {
		if strings.Contains(st, gone) {
			t.Errorf("Pod status= carries %s: %s", gone, st)
		}
	}
}

// quantity_notes says what a suspicious unit really means.
func TestQuantityNotes(t *testing.T) {
	ps := defaultedPodSpec()
	ps.Containers[0].Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500"), corev1.ResourceMemory: resource.MustParse("512")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("512m")},
	}
	got := headDetail(t, "Deployment", "spec.container", "quantity_notes", deploymentWith(ps))
	want := "limits.memory=512m is 0.512 bytes (m = milli; MiB is Mi)," +
		"requests.cpu=500 is 500 cores (no unit; millicores are m)," +
		"requests.memory=512 is 512 bytes (no unit; MiB is Mi)"
	if got != want {
		t.Errorf("quantity_notes:\n got %q\nwant %q", got, want)
	}
	ps.Containers[0].Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("512Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("1G")},
	}
	if got := headDetail(t, "Deployment", "spec.container", "quantity_notes", deploymentWith(ps)); got != "" {
		t.Errorf("ordinary quantities got notes: %q", got)
	}
}
