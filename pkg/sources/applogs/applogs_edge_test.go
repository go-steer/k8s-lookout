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

package applogs

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/flowcontrol"

	"github.com/go-steer/k8s-lookout/pkg/engine"
)

// TestSustainedSurgeStaysFired: a surge that outlasts the baseline
// window must not raise its own bar until it "recovers" while still
// running. 1% errors for 40 minutes, then 30% for 80.
func TestSustainedSurgeStaysFired(t *testing.T) {
	h := newHarness(t, Config{})
	h.deployment("pricing", "pricing-api", t0.Add(-3*time.Hour), "pricing-api-a")
	h.k.add("pricing", "pricing-api-a", "app", minutes(t0, 40, 100, 1, upstream504)...)
	h.k.add("pricing", "pricing-api-a", "app", minutes(t0.Add(40*time.Minute), 80, 100, 30, upstream504)...)
	inc := engine.Incident{Key: engine.EventKey{UID: "deploy-pricing-api", Reason: ReasonErrorRateJump}}

	h.run(t0.Add(119 * time.Minute))
	if len(h.signals) != 1 {
		t.Fatalf("signals = %d, want one surge and no re-fire", len(h.signals))
	}
	if c, ok := h.s.Clearance(inc); !ok || c.Cleared {
		t.Errorf("clearance 80 minutes into a running surge = %+v ok=%v, want not cleared", c, ok)
	}
}

// TestSecretStraddlingTheTemplateCutIsMasked: the template is cut to
// maxTemplateBytes; a key crossing the cut must be masked on the whole
// line first, or a fixed-length matcher no longer sees it.
func TestSecretStraddlingTheTemplateCutIsMasked(t *testing.T) {
	h := newHarness(t, Config{})
	key := "AIzaSyD" + strings.Repeat("Q", 32)
	errLine := "level=error " + strings.Repeat("upstream ", 14) + "key " + key
	if i := strings.Index(errLine, key); i >= maxTemplateBytes || i+len(key) <= maxTemplateBytes {
		t.Fatalf("fixture: key at %d..%d does not straddle %d", i, i+len(key), maxTemplateBytes)
	}
	h.deployment("pay", "gateway", t0.Add(-time.Hour), "gateway-a")
	h.k.add("pay", "gateway-a", "app", minutes(t0, 20, 60, 0, "")...)
	h.k.add("pay", "gateway-a", "app", minutes(t0.Add(20*time.Minute), 8, 60, 30, errLine)...)
	h.run(t0.Add(27 * time.Minute))
	if len(h.signals) != 1 {
		t.Fatalf("signals = %d, want one", len(h.signals))
	}
	if msg := h.signals[0].Message; strings.Contains(msg, "AIzaSyDQQQ") {
		t.Errorf("message carries part of the key: %s", msg)
	}
}

// TestSidecarRestartDoesNotRecount: a sidecar restart makes the pod
// ineligible for RestartQuiet; when it returns, the app stream resumes
// from its cursor instead of backfilling lines already counted.
func TestSidecarRestartDoesNotRecount(t *testing.T) {
	h := newHarness(t, Config{})
	p := runningPod("ns", "solo", t0.Add(-time.Hour), nil)
	p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "istio-proxy"})
	p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{
		Name: "istio-proxy", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	})
	h.addPod(p)
	h.k.add("ns", "solo", "app", minutes(t0.Add(-40*time.Minute), 60, 10, 0, "")...)
	h.run(t0.Add(5 * time.Minute))
	before := h.s.Stats().Lines

	restarted := p.DeepCopy()
	restarted.Status.ContainerStatuses[1].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(*h.clock)}
	if err := h.pods.Update(restarted); err != nil {
		t.Fatal(err)
	}
	h.run(t0.Add(15 * time.Minute)) // inside RestartQuiet throughout
	if got := h.s.Stats().Lines - before; got != 0 {
		t.Fatalf("read %d lines from an ineligible pod", got)
	}
	settled := restarted.DeepCopy()
	settled.Status.ContainerStatuses[1].LastTerminationState.Terminated.FinishedAt = metav1.NewTime(t0.Add(-time.Hour))
	if err := h.pods.Update(settled); err != nil {
		t.Fatal(err)
	}
	h.s.pollOnce(context.Background())
	// About 11 new minutes × 10 lines; a backfill would be ~380.
	if got := h.s.Stats().Lines - before; got > 130 {
		t.Errorf("counted %d lines on return, want only the ~110 written since the last read", got)
	}
}

// TestLongLineDoesNotStallTheStream: a line over maxLineBytes is
// counted on its prefix and the cursor moves past it.
func TestLongLineDoesNotStallTheStream(t *testing.T) {
	h := newHarness(t, Config{})
	h.addPod(runningPod("ns", "solo", t0.Add(-time.Hour), nil))
	h.k.add("ns", "solo", "app", minutes(t0.Add(-10*time.Minute), 10, 10, 0, "")...)
	h.run(t0)
	h.k.add("ns", "solo", "app", line{t0.Add(10 * time.Second), "ERROR " + strings.Repeat("x", 70<<10)})
	h.k.add("ns", "solo", "app", minutes(t0.Add(20*time.Second), 10, 10, 0, "")...)
	before := h.s.Stats()
	*h.clock = t0.Add(time.Minute)
	h.run(t0.Add(11 * time.Minute))
	after := h.s.Stats()
	if got := after.Lines - before.Lines; got != 101 {
		t.Errorf("counted %d lines after the long one was written, want 101 (it and the 100 after it)", got)
	}
	if got := after.ErrorLines - before.ErrorLines; got != 1 {
		t.Errorf("error lines = %d, want the long line's 1", got)
	}
}

// TestFocusedChurnCannotStarveTheRest: workloads with new pods take at
// most half the budget, so under constant churn the others still rotate.
func TestFocusedChurnCannotStarveTheRest(t *testing.T) {
	h := newHarness(t, Config{QPS: 4.0 / 60})
	for _, n := range []string{"a", "b", "c", "d", "e", "f"} {
		h.deployment("churn", "new-"+n, t0.Add(-time.Minute), "new-"+n+"-p")
	}
	h.deployment("shop", "old-x", t0.Add(-time.Hour), "old-x-p")
	h.deployment("shop", "old-y", t0.Add(-time.Hour), "old-y-p")
	// Uncapped, the six focused workloads would fill every cycle.
	h.run(t0.Add(time.Minute))
	if len(h.k.reads) != 8 {
		t.Fatalf("reads = %v, want 8 (the budget, twice)", h.k.reads)
	}
	all := strings.Join(h.k.reads, " ")
	for _, want := range []string{"old-x-p", "old-y-p"} {
		if !strings.Contains(all, want) {
			t.Errorf("two cycles never read %s beside six focused workloads: %v", want, h.k.reads)
		}
	}
}

// TestDeletedWorkloadClearsAsDeleted: a fired workload with no pod left
// clears as object_deleted at the next cycle, not after StateTTL.
func TestDeletedWorkloadClearsAsDeleted(t *testing.T) {
	h := newHarness(t, Config{})
	h.deployment("pricing", "pricing-api", t0.Add(-time.Hour), "pricing-api-a")
	h.k.add("pricing", "pricing-api-a", "app", minutes(t0, 20, 60, 0, "")...)
	h.k.add("pricing", "pricing-api-a", "app", minutes(t0.Add(20*time.Minute), 8, 60, 30, upstream504)...)
	h.run(t0.Add(27 * time.Minute))
	if len(h.signals) != 1 {
		t.Fatalf("signals = %d, want one", len(h.signals))
	}
	obj, ok, err := h.pods.GetByKey("pricing/pricing-api-a")
	if err != nil || !ok {
		t.Fatalf("fixture pod missing: %v", err)
	}
	if err := h.pods.Delete(obj); err != nil {
		t.Fatal(err)
	}
	h.run(t0.Add(28 * time.Minute))
	inc := engine.Incident{Key: engine.EventKey{UID: "deploy-pricing-api", Reason: ReasonErrorRateJump}}
	if c, ok := h.s.Clearance(inc); !ok || !c.Cleared || c.Resolution != engine.ResolutionObjectDeleted {
		t.Errorf("clearance after the workload's last pod went = %+v ok=%v, want object_deleted", c, ok)
	}
}

// TestRestartingPodIsNotDeleted: a pod ineligible for a restart still
// exists, so its workload's incident does not clear as deleted.
func TestRestartingPodIsNotDeleted(t *testing.T) {
	h := newHarness(t, Config{})
	h.deployment("pricing", "pricing-api", t0.Add(-time.Hour), "pricing-api-a")
	h.k.add("pricing", "pricing-api-a", "app", minutes(t0, 20, 60, 0, "")...)
	h.k.add("pricing", "pricing-api-a", "app", minutes(t0.Add(20*time.Minute), 8, 60, 30, upstream504)...)
	h.run(t0.Add(27 * time.Minute))
	obj, _, _ := h.pods.GetByKey("pricing/pricing-api-a")
	p := obj.(*corev1.Pod).DeepCopy()
	p.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(*h.clock)}
	if err := h.pods.Update(p); err != nil {
		t.Fatal(err)
	}
	h.run(t0.Add(28 * time.Minute))
	inc := engine.Incident{Key: engine.EventKey{UID: "deploy-pricing-api", Reason: ReasonErrorRateJump}}
	if c, ok := h.s.Clearance(inc); !ok || c.Cleared {
		t.Errorf("clearance while the pod restarts = %+v ok=%v, want not cleared", c, ok)
	}
}

// slowGetter serves a short stream and advances a shared clock per read.
type slowGetter struct {
	clock   *atomic.Int64 // unix nanoseconds
	perRead time.Duration
	mu      sync.Mutex
	reads   []string
}

func (g *slowGetter) Stream(_ context.Context, _, pod string, _ *corev1.PodLogOptions) (io.ReadCloser, error) {
	g.mu.Lock()
	g.reads = append(g.reads, pod)
	g.mu.Unlock()
	at := time.Unix(0, g.clock.Add(int64(g.perRead)))
	return io.NopCloser(strings.NewReader(at.UTC().Format(time.RFC3339Nano) + " ok\n")), nil
}

// TestCycleStopsAtItsInterval: when reads are slow, the cycle stops
// dispatching at its interval and the reads it had no time for go
// first in the next cycle instead of losing their place.
func TestCycleStopsAtItsInterval(t *testing.T) {
	h := newHarness(t, Config{Workers: 1})
	var clock atomic.Int64
	clock.Store(t0.UnixNano())
	g := &slowGetter{clock: &clock, perRead: 25 * time.Second}
	h.s.getter = g
	h.s.now = func() time.Time { return time.Unix(0, clock.Load()).UTC() }
	names := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	for _, n := range names {
		h.deployment("shop", "svc-"+n, t0.Add(-time.Hour), "svc-"+n+"-p")
	}
	h.s.pollOnce(context.Background())
	first := append([]string(nil), g.reads...)
	if len(first) == 0 || len(first) >= len(names) {
		t.Fatalf("first cycle read %d of %d workloads, want it cut at the 60s interval", len(first), len(names))
	}
	g.mu.Lock()
	g.reads = nil
	g.mu.Unlock()
	h.s.pollOnce(context.Background())
	if len(g.reads) == 0 {
		t.Fatal("second cycle read nothing")
	}
	for _, r := range first {
		if g.reads[0] == r {
			t.Errorf("second cycle started with %s, already read; want a workload the first cycle had no time for (first=%v)", r, first)
		}
	}
}

// TestDeniedReplicaSetsDoNotBlockTheSource: the ReplicaSet grant is
// optional; a denied list must not hold the first cycle forever.
func TestDeniedReplicaSetsDoNotBlockTheSource(t *testing.T) {
	cs := fake.NewClientset()
	cs.PrependReactor("list", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "apps", Resource: "replicasets"}, "", nil)
	})
	clock := t0
	s := New(cs, Config{})
	s.getter = &fakeKubelet{clock: &clock, streams: map[string][]line{}, fail: map[string]error{}}
	s.limiter = flowcontrol.NewFakeAlwaysRateLimiter()
	s.rsSyncWait = 200 * time.Millisecond
	cycled := make(chan struct{}, 1)
	s.WithCycleHook(func(Stats) {
		select {
		case cycled <- struct{}{}:
		default:
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx, func(engine.Signal) {}) }()
	select {
	case <-cycled:
	case <-time.After(10 * time.Second):
		t.Fatal("no cycle ran with the ReplicaSet list denied")
	}
}

func TestWorkersFollowTheBudget(t *testing.T) {
	for _, tc := range []struct {
		qps  float64
		want int
	}{{1, 4}, {20, 20}, {500, 64}} {
		if got := (Config{QPS: tc.qps}).normalize().Workers; got != tc.want {
			t.Errorf("QPS %v: workers = %d, want %d", tc.qps, got, tc.want)
		}
	}
}
