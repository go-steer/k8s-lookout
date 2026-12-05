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

import (
	"strings"
	"testing"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// TestBundleDeltaSectionCarriesReadinessFlapping is #880 on the
// bundle: the eval's probe-flap bundle showed one Unhealthy event and
// ready=0, and agents read "down". The delta section now judges the
// pod with the events the events section already listed, and says
// flapping — once, from one List.
func TestBundleDeltaSectionCarriesReadinessFlapping(t *testing.T) {
	flapping := apiPod("api-"+hash+"-aaaaa", false)
	flapping.UID = "uid-flapping"
	flapping.Spec.Containers[0].ReadinessProbe = &corev1.Probe{PeriodSeconds: 2, FailureThreshold: 1}
	flapping.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodReady, Status: corev1.ConditionFalse,
		LastTransitionTime: metav1.NewTime(fixedNow.Add(-6 * time.Second)),
	}}
	flapping.Status.ContainerStatuses[0].Ready = false
	logs := &fakeLogs{streams: map[string]string{"prod/api-" + hash + "-aaaaa/api": ""}}
	objs := []runtime.Object{
		deployment(0, 1, 0), replicaSet(), flapping,
		configMap("log.level"), service(), slice("api-" + hash + "-aaaaa"), serviceAccount(), node(),
		&corev1.Event{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "flap"},
			InvolvedObject: corev1.ObjectReference{
				Kind: "Pod", Namespace: ns, Name: flapping.Name, UID: flapping.UID,
				FieldPath: "spec.containers{api}",
			},
			Type: corev1.EventTypeWarning, Reason: "Unhealthy",
			Message:        "Readiness probe failed: HTTP probe failed with statuscode: 503",
			Count:          25,
			FirstTimestamp: metav1.NewTime(fixedNow.Add(-9 * time.Minute)),
			LastTimestamp:  metav1.NewTime(fixedNow.Add(-10 * time.Second)),
		},
	}
	cmd := testCommand(logs, objs...)
	res := checktest.Run(t, cmd, "--workload=Deployment/prod/api")
	if res.Code != emit.ExitData {
		t.Fatalf("exit = %d, stderr = %s", res.Code, res.Stderr)
	}
	var flap string
	for _, line := range strings.Split(res.Stdout, "\n") {
		if strings.Contains(line, "kind=pod.probe_flap") {
			flap = line
		}
		if strings.Contains(line, "kind=pod.notready") {
			t.Errorf("the flapping pod also read as not ready: %s", line)
		}
	}
	if !strings.Contains(flap, "section=delta") || !strings.Contains(flap, "name=api-"+hash+"-aaaaa") || !strings.Contains(flap, "readiness=NotReady") {
		t.Errorf("want a pod.probe_flap in the delta section, got %q\n%s", flap, res.Stdout)
	}
}
