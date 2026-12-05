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

package inventory

// #885: a listing narrowed by neither kind nor namespace returns counts
// per namespace and kind; any narrowing, or --verbose, returns rows.

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

func clusterFixture() []*unstructured.Unstructured {
	running := map[string]any{"status": map[string]any{"phase": "Running"}}
	return []*unstructured.Unstructured{
		obj("apps/v1", "Deployment", "shop", "api", time.Hour, nil),
		obj("v1", "Pod", "shop", "api-1", time.Hour, running),
		obj("v1", "Pod", "shop", "api-2", time.Hour, running),
		obj("v1", "Service", "shop", "api", time.Hour, map[string]any{"spec": map[string]any{"type": "ClusterIP", "clusterIP": "10.0.0.1"}}),
		obj("v1", "Pod", "kube-system", "coredns-1", time.Hour, running),
		obj("v1", "ConfigMap", "kube-system", "coredns", time.Hour, map[string]any{"data": map[string]any{"Corefile": "x"}}),
	}
}

func TestWholeClusterDefaultsToCounts(t *testing.T) {
	for _, args := range [][]string{nil, {"-A"}} {
		res := checktest.Run(t, listCmd(t, clusterFixture()...), args...)
		if res.Code != emit.ExitData {
			t.Fatalf("%v: exit %d, stderr: %s", args, res.Code, res.Stderr)
		}
		want := strings.Join([]string{
			"kind=inventory.count severity=info namespace=kube-system kind_of_object=Pod count=1",
			"kind=inventory.count severity=info namespace=kube-system kind_of_object=ConfigMap count=1",
			"kind=inventory.count severity=info namespace=shop kind_of_object=Deployment count=1",
			"kind=inventory.count severity=info namespace=shop kind_of_object=Pod count=2",
			"kind=inventory.count severity=info namespace=shop kind_of_object=Service count=1",
		}, "\n")
		if got := strings.Join(findingLines(t, res.Stdout), "\n"); got != want {
			t.Errorf("%v: rows =\n%s\nwant\n%s", args, got, want)
		}
		sum := summaryLine(t, res.Stdout)
		if v, _ := field(sum, "counts_only"); v != "true" {
			t.Errorf("%v: summary should say counts_only=true: %s", args, sum)
		}
		// scanned still counts objects, findings counts rows.
		if v, _ := field(sum, "scanned"); v != "6" {
			t.Errorf("%v: scanned = %s, want 6 objects: %s", args, v, sum)
		}
	}
}

func TestNarrowedOrVerboseListingKeepsRows(t *testing.T) {
	for _, args := range [][]string{
		{"--verbose"},
		{"-A", "--verbose"},
		{"--kinds=pods"},
		{"--namespace=shop"},
	} {
		res := checktest.Run(t, listCmd(t, clusterFixture()...), args...)
		if res.Code != emit.ExitData {
			t.Fatalf("%v: exit %d, stderr: %s", args, res.Code, res.Stderr)
		}
		if strings.Contains(res.Stdout, "kind=inventory.count") || strings.Contains(res.Stdout, "counts_only") {
			t.Errorf("%v: a narrowed or verbose listing must be rows:\n%s", args, res.Stdout)
		}
		if !strings.Contains(res.Stdout, "kind=inventory.object") {
			t.Errorf("%v: expected inventory.object rows:\n%s", args, res.Stdout)
		}
	}
}

func TestCountRowsTruncateAndSaySo(t *testing.T) {
	res := checktest.Run(t, listCmd(t, clusterFixture()...), "--max=2")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if n := len(findingLines(t, res.Stdout)); n != 2 {
		t.Errorf("want 2 count rows, got %d:\n%s", n, res.Stdout)
	}
	if v, _ := field(summaryLine(t, res.Stdout), "truncated"); v != "3" {
		t.Errorf("truncated = %q, want 3 count rows left out:\n%s", v, res.Stdout)
	}
}

func TestCountsContract(t *testing.T) {
	checktest.VerifyContract(t, listCmd(t, clusterFixture()...))
	checktest.VerifyContract(t, listCmd(t, clusterFixture()...), "--verbose")
}
