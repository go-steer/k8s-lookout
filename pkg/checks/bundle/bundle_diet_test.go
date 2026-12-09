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

// The default bundle's diet (#911). The fixtures are the shapes the
// core eval set's bundles take: a two-replica Deployment crash-looping
// behind a Service (both pods failing the same way, the kubelet's
// BackOff events repeating what the delta section says), and a Job
// killed by its activeDeadlineSeconds. Each renders twice: the default
// and --verbose, which must still carry everything the default leaves
// out.

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// dietBlob stands in for the zlib+base64 payload inline-script
// fixtures exec: unreadable to an agent, and long.
const dietBlob = "eNpdUtFq3DAQfPdXLIKCnbjG6SUUUvRQyAUCpT2StK+HsdYX9WRJ1Uq+Xkv/PSs7OdrqQdaOxMzsjvXoXYiguohRj1jDd3K2Bkc1hM4qN9aQ8ULhAMbtSoMTmhpG2tVwdrY/VNcF8ArYg4TfIpK4PpE1p4N1h/JU5O2Xs9ik"

func dietEvent(name, kind, obj string, uid types.UID, typ, reason, msg, source string, count int32, ago time.Duration) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: ns, Name: name},
		InvolvedObject: corev1.ObjectReference{Kind: kind, Namespace: ns, Name: obj, UID: uid},
		Type:           typ, Reason: reason, Message: msg, Count: count,
		Source:         corev1.EventSource{Component: source},
		FirstTimestamp: metav1.NewTime(fixedNow.Add(-ago)),
		LastTimestamp:  metav1.NewTime(fixedNow.Add(-ago + 40*time.Second)),
	}
}

// dietObjects: Deployment orders, both replicas of its current
// revision crash-looping (exit 1) and failing readiness, behind the
// Service orders whose slice has no ready endpoint.
func dietObjects() []runtime.Object {
	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:    "orders",
			Image:   "python:3.12-alpine",
			Command: []string{"python", "-u", "-c", "import zlib,base64;exec(zlib.decompress(base64.b64decode('" + dietBlob + "')))"},
			Ports:   []corev1.ContainerPort{{Name: "http", ContainerPort: 8080, Protocol: corev1.ProtocolTCP}},
			ReadinessProbe: &corev1.Probe{
				ProbeHandler:  corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromString("http")}},
				PeriodSeconds: 5, FailureThreshold: 3,
			},
			EnvFrom: []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "orders-config"}}}},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
				Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("128Mi")},
			},
		}},
	}
	labels := map[string]string{"app.kubernetes.io/name": "orders"}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orders",
			Labels:      map[string]string{"app.kubernetes.io/name": "orders", "app.kubernetes.io/part-of": "shop"},
			Annotations: map[string]string{"deployment.kubernetes.io/revision": "2"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr(int32(2)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: ptr(intstr.FromString("25%")), MaxUnavailable: ptr(intstr.FromString("25%"))}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: podSpec},
		},
		Status: appsv1.DeploymentStatus{Replicas: 2, UpdatedReplicas: 2, UnavailableReplicas: 2,
			Conditions: []appsv1.DeploymentCondition{
				{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionFalse, Reason: "MinimumReplicasUnavailable",
					Message: "Deployment does not have minimum availability.", LastTransitionTime: metav1.NewTime(fixedNow.Add(-4 * time.Minute))},
				{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, Reason: "ReplicaSetUpdated"},
			}},
	}
	rs := func(rev, name, image string, replicas int32, age time.Duration) *appsv1.ReplicaSet {
		tpl := *podSpec.DeepCopy()
		tpl.Containers[0].Image = image
		return &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name,
				Annotations:       map[string]string{"deployment.kubernetes.io/revision": rev},
				OwnerReferences:   []metav1.OwnerReference{{Kind: "Deployment", Name: "orders", Controller: ptr(true)}},
				CreationTimestamp: metav1.NewTime(fixedNow.Add(-age))},
			Spec:   appsv1.ReplicaSetSpec{Replicas: &replicas, Template: corev1.PodTemplateSpec{Spec: tpl}},
			Status: appsv1.ReplicaSetStatus{Replicas: replicas},
		}
	}
	pod := func(suffix, ip string, uid types.UID, restarts int32) *corev1.Pod {
		spec := *podSpec.DeepCopy()
		spec.NodeName = "node-1"
		spec.ServiceAccountName = "default"
		spec.Volumes = []corev1.Volume{{Name: "kube-api-access-" + suffix, VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{{
				ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}}}}}}
		spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "kube-api-access-" + suffix,
			MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true}}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orders-6d9f7c-" + suffix, UID: uid,
				Labels:          map[string]string{"app.kubernetes.io/name": "orders", "pod-template-hash": "6d9f7c"},
				OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "orders-6d9f7c", Controller: ptr(true)}}},
			Spec: spec,
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip,
				StartTime:  ptr(metav1.NewTime(fixedNow.Add(-4 * time.Minute))),
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: "orders", RestartCount: restarts,
					State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
					LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}}}},
		}
	}
	a, b := pod("aaaaa", "10.0.0.11", "0b6c2a1e-5d1f-4c3b-9e8a-1f2d3c4b5a61", 5), pod("bbbbb", "10.0.0.12", "7e4d3c2b-1a09-4f8e-8d7c-6b5a4f3e2d10", 4)
	notReady := false
	sl := &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Namespace: ns, Name: "orders-x7k2p", Labels: map[string]string{discoveryv1.LabelServiceName: "orders"}},
		AddressType: discoveryv1.AddressTypeIPv4,
	}
	for _, p := range []*corev1.Pod{a, b} {
		sl.Endpoints = append(sl.Endpoints, discoveryv1.Endpoint{Addresses: []string{p.Status.PodIP},
			Conditions: discoveryv1.EndpointConditions{Ready: &notReady},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: ns, Name: p.Name}})
	}
	objs := []runtime.Object{
		dep,
		rs("2", "orders-6d9f7c", "python:3.12-alpine", 2, 4*time.Minute),
		rs("1", "orders-58b4c9", "python:3.11-alpine", 0, 26*time.Hour),
		a, b,
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orders"},
			Spec: corev1.ServiceSpec{Selector: labels,
				Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("http"), Protocol: corev1.ProtocolTCP}}}},
		sl,
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orders-config"}, Data: map[string]string{"DB_HOST": "db"}},
		serviceAccount(),
		node(),
		dietEvent("d1", "Deployment", "orders", "", corev1.EventTypeNormal, "ScalingReplicaSet", "Scaled up replica set orders-6d9f7c from 0 to 2", "deployment-controller", 1, 4*time.Minute),
		dietEvent("r1", "ReplicaSet", "orders-6d9f7c", "", corev1.EventTypeNormal, "SuccessfulCreate", "Created pod: orders-6d9f7c-bbbbb", "replicaset-controller", 2, 4*time.Minute),
	}
	for i, p := range []*corev1.Pod{a, b} {
		n := p.Name
		ip := p.Status.PodIP
		k := string(rune('a' + i))
		objs = append(objs,
			dietEvent("p"+k+"1", "Pod", n, p.UID, corev1.EventTypeNormal, "Scheduled", "Successfully assigned prod/"+n+" to node-1", "default-scheduler", 1, 4*time.Minute),
			dietEvent("p"+k+"2", "Pod", n, p.UID, corev1.EventTypeNormal, "Pulled", `Container image "python:3.12-alpine" already present on machine`, "kubelet", 5, 4*time.Minute),
			dietEvent("p"+k+"3", "Pod", n, p.UID, corev1.EventTypeNormal, "Created", "Created container: orders", "kubelet", 5, 4*time.Minute),
			dietEvent("p"+k+"4", "Pod", n, p.UID, corev1.EventTypeNormal, "Started", "Started container orders", "kubelet", 5, 4*time.Minute),
			dietEvent("p"+k+"5", "Pod", n, p.UID, corev1.EventTypeWarning, "BackOff",
				"Back-off restarting failed container orders in pod "+n+"_prod("+string(p.UID)+")", "kubelet", 9, 3*time.Minute),
			dietEvent("p"+k+"6", "Pod", n, p.UID, corev1.EventTypeWarning, "Unhealthy",
				`Readiness probe failed: Get "http://`+ip+`:8080/readyz": dial tcp `+ip+`:8080: connect: connection refused`, "kubelet", 6, 3*time.Minute),
		)
	}
	return objs
}

func dietLogs() *fakeLogs {
	stream := strings.Join([]string{
		`2026-06-30T23:57:00.000000000Z {"level": "info", "msg": "loading catalog", "pct": 10}`,
		`2026-06-30T23:57:01.000000000Z {"level": "info", "msg": "loading catalog", "pct": 20}`,
	}, "\n") + "\n"
	return &fakeLogs{streams: map[string]string{
		"prod/orders-6d9f7c-aaaaa/orders": stream,
		"prod/orders-6d9f7c-bbbbb/orders": stream,
	}}
}

// dietJobObjects: the Job orders-export-20260630, failed by its
// activeDeadlineSeconds after its pod was deleted.
func dietJobObjects() []runtime.Object {
	uid := "97aa343a-3e25-4c79-a756-6abda865032f"
	autoLabels := map[string]string{
		"batch.kubernetes.io/controller-uid": uid, "controller-uid": uid,
		"batch.kubernetes.io/job-name": "orders-export-20260630", "job-name": "orders-export-20260630",
	}
	tplLabels := map[string]string{"app.kubernetes.io/name": "orders-export"}
	for k, v := range autoLabels {
		tplLabels[k] = v
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orders-export-20260630",
			Labels: map[string]string{"app.kubernetes.io/name": "orders-export"}},
		Spec: batchv1.JobSpec{
			Parallelism: ptr(int32(1)), Completions: ptr(int32(1)), BackoffLimit: ptr(int32(3)),
			ActiveDeadlineSeconds: ptr(int64(45)),
			CompletionMode:        ptr(batchv1.NonIndexedCompletion),
			Suspend:               ptr(false),
			ManualSelector:        ptr(false),
			PodReplacementPolicy:  ptr(batchv1.TerminatingOrFailed),
			Selector:              &metav1.LabelSelector{MatchLabels: map[string]string{"batch.kubernetes.io/controller-uid": uid}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: tplLabels},
				Spec: corev1.PodSpec{
					RestartPolicy:                 corev1.RestartPolicyNever,
					TerminationGracePeriodSeconds: ptr(int64(5)),
					DNSPolicy:                     corev1.DNSClusterFirst,
					SchedulerName:                 "default-scheduler",
					Containers: []corev1.Container{{
						Name:    "export",
						Image:   "python:3.12-alpine",
						Command: []string{"python", "-u", "-c", "import zlib,base64;exec(zlib.decompress(base64.b64decode('" + dietBlob + "')))"},
						Env:     []corev1.EnvVar{{Name: "EXPORT_DATE", Value: "2026-06-29"}},
						EnvFrom: []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "orders-export-config"}}}},
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("64Mi")}},
						ImagePullPolicy:          corev1.PullIfNotPresent,
						TerminationMessagePath:   "/dev/termination-log",
						TerminationMessagePolicy: corev1.TerminationMessageReadFile,
					}},
				},
			},
		},
		Status: batchv1.JobStatus{Failed: 1, Conditions: []batchv1.JobCondition{
			{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded",
				Message: "Job was active longer than specified deadline", LastTransitionTime: metav1.NewTime(fixedNow.Add(-6 * time.Minute))},
			{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded",
				Message: "Job was active longer than specified deadline", LastTransitionTime: metav1.NewTime(fixedNow.Add(-6 * time.Minute))},
		}},
	}
	return []runtime.Object{
		job,
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orders-export-config"},
			Data: map[string]string{"EXPORT_DEST": "gs://bucket", "EXPORT_FORMAT": "csv"}},
		serviceAccount(),
		node(),
		dietEvent("j1", "Job", job.Name, "", corev1.EventTypeNormal, "SuccessfulCreate", "Created pod: orders-export-20260630-x2x9q", "job-controller", 1, 7*time.Minute),
		dietEvent("j2", "Job", job.Name, "", corev1.EventTypeNormal, "SuccessfulDelete", "Deleted pod: orders-export-20260630-x2x9q", "job-controller", 1, 6*time.Minute),
		dietEvent("j3", "Job", job.Name, "", corev1.EventTypeWarning, "DeadlineExceeded", "Job was active longer than specified deadline", "job-controller", 1, 6*time.Minute),
	}
}

func dietRun(t *testing.T, logs *fakeLogs, objs []runtime.Object, args ...string) string {
	t.Helper()
	res := checktest.Run(t, testCommand(logs, objs...), args...)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	return res.Stdout
}

// TestDietGoldens pins the default and --verbose renderings of the
// core-shaped fixtures.
func TestDietGoldens(t *testing.T) {
	for _, tc := range []struct {
		name string
		logs *fakeLogs
		objs []runtime.Object
		args []string
	}{
		{"diet-deployment", dietLogs(), dietObjects(), []string{"--workload=Deployment/prod/orders"}},
		{"diet-pod", dietLogs(), dietObjects(), []string{"--workload=Pod/prod/orders-6d9f7c-aaaaa"}},
		{"diet-job", &fakeLogs{}, dietJobObjects(), []string{"--workload=Job/prod/orders-export-20260630"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checktest.Golden(t, "testdata/"+tc.name+".golden", dietRun(t, tc.logs, tc.objs, tc.args...))
			checktest.Golden(t, "testdata/"+tc.name+"-verbose.golden", dietRun(t, tc.logs, tc.objs, append(tc.args, "--verbose")...))
			checktest.VerifyContract(t, testCommand(tc.logs, tc.objs...), tc.args...)
			checktest.VerifyContract(t, testCommand(tc.logs, tc.objs...), append(tc.args, "--verbose")...)
		})
	}
}
