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

package health_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/checks/health"
	"github.com/go-steer/k8s-lookout/pkg/cloud"
	"github.com/go-steer/k8s-lookout/pkg/emit"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

// TestYoungPodsAreCountedOnTheScorecard (#879): a healthy pending
// category with a pod too new to judge says so on the summary line, as
// triage delta does; and a refused Events read is named on the two
// categories it would have informed rather than dropped.
func TestYoungPodsAreCountedOnTheScorecard(t *testing.T) {
	young := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "fresh-1", CreationTimestamp: ago(time.Minute)},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	objs := append(healthyObjects(t), young)

	res := checktest.Run(t, testCommand(objs...))
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	lines := strings.Split(strings.TrimSuffix(res.Stdout, "\n"), "\n")
	if sum := lines[len(lines)-1]; !strings.Contains(sum, " young=1") {
		t.Errorf("summary = %q, want young=1", sum)
	}
	checktest.VerifyContract(t, testCommand(objs...)) // the note is declared

	cs := fake.NewClientset(objs...)
	checktest.RefuseRead(&cs.Fake, schema.GroupResource{Resource: "events"})
	cmd := health.New(health.Deps{
		Client:   func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		Provider: func(context.Context) (cloud.Provider, error) { return cloud.NoProvider, nil },
		Now:      func() time.Time { return fixedNow },
	})
	res = checktest.Run(t, cmd)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if !strings.Contains(line, "kind=health.category") {
			continue
		}
		rec := parseLine(t, line)
		switch rec["category"] {
		case "crashloops", "pending":
			if rec["status"] != "healthy" || !strings.Contains(rec["unverified"], "list events") {
				t.Errorf("%s: status=%q unverified=%q, want healthy with the events refusal named", rec["category"], rec["status"], rec["unverified"])
			}
		}
	}
}
