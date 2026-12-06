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

package top_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	metricsv "k8s.io/metrics/pkg/client/clientset/versioned"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/checks/top"
	"github.com/go-steer/k8s-lookout/pkg/cloud"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/kube"
)

// defaultedFixture: one container near a memory limit LimitRanger set
// (the Deployment declared none), one near a limit its spec set.
func defaultedFixture(t *testing.T) (*fake.Clientset, func() top.Deps) {
	t.Helper()
	metrics := newMetricsFake(t,
		podMetrics("shop", "thumb-1", "app", "10m", "94Mi"), // 97.9% of 96Mi
		podMetrics("shop", "api-1", "app", "10m", "500Mi"),  // 97.7% of 512Mi
	)
	defaulted := pod("shop", "thumb-1", "node-1", "app", "", "96Mi")
	defaulted.Annotations = map[string]string{kube.LimitRangerAnnotation: "LimitRanger plugin set: memory request for container app; memory limit for container app"}
	objs := []runtime.Object{
		defaulted,
		pod("shop", "api-1", "node-1", "app", "", "512Mi"),
		limitRange("shop", "mem-defaults", "", "96Mi", "", ""),
	}
	cs := fake.NewClientset(objs...)
	return cs, func() top.Deps {
		return top.Deps{
			Client:   func(context.Context) (kubernetes.Interface, error) { return cs, nil },
			Metrics:  func(context.Context) (metricsv.Interface, error) { return metrics, nil },
			Provider: func(context.Context) (cloud.Provider, error) { return cloud.NoProvider, nil },
			Now:      func() time.Time { return fixedNow },
		}
	}
}

// TestSaturationNamesWhereTheLimitCameFrom (#899): a row near a limit
// a namespace LimitRange defaulted names the LimitRange; a row near a
// limit the manifest set says nothing about its source.
func TestSaturationNamesWhereTheLimitCameFrom(t *testing.T) {
	_, deps := defaultedFixture(t)
	res := checktest.Run(t, top.New(deps()), "--namespace=shop")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d: %s", res.Code, res.Stderr)
	}
	got := map[string]map[string]string{}
	for _, r := range findingLines(t, res.Stdout) {
		if r["kind"] == "top.saturation" {
			got[r["name"]] = r
		}
	}
	if r := got["thumb-1"]; r["limit_source"] != "LimitRange/mem-defaults" || r["request"] != "96.0MiB" {
		t.Errorf("thumb-1 = %v", r)
	}
	// A limit the manifest set is the assumed case: no limit_source.
	if r := got["api-1"]; r["request"] != "512.0MiB" {
		t.Errorf("api-1 = %v", r)
	} else if _, ok := r["limit_source"]; ok {
		t.Errorf("api-1 carries limit_source for a spec limit: %v", r)
	}
}

// TestLimitRangesRefusedDegrades: a credential that cannot list
// LimitRanges keeps every row; the defaulted limit reads as a bare
// LimitRange and a read.unavailable record says what was lost.
func TestLimitRangesRefusedDegrades(t *testing.T) {
	cs, deps := defaultedFixture(t)
	asked := checktest.RefuseRead(&cs.Fake, schema.GroupResource{Resource: "limitranges"})
	res := checktest.Run(t, top.New(deps()), "--namespace=shop")
	if res.Code != emit.ExitData || !asked() {
		t.Fatalf("exit %d (asked %v): %s", res.Code, asked(), res.Stderr)
	}
	var refusal, thumb map[string]string
	for _, r := range findingLines(t, res.Stdout) {
		switch {
		case r["kind"] == checks.KindReadUnavailable:
			refusal = r
		case r["name"] == "thumb-1":
			thumb = r
		}
	}
	if refusal == nil || !strings.Contains(refusal["message"], "list limitranges") {
		t.Errorf("refusal = %v", refusal)
	}
	if thumb["limit_source"] != "LimitRange" {
		t.Errorf("thumb-1 = %v", thumb)
	}
}

func TestLimitSourceContract(t *testing.T) {
	_, deps := defaultedFixture(t)
	checktest.VerifyContract(t, top.New(deps()), "--namespace=shop")
}
