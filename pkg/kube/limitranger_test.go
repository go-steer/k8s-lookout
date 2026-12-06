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

package kube

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLimitRangerDefaults(t *testing.T) {
	pod := func(v string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{LimitRangerAnnotation: v}}}
	}
	// The plugin's own wording (plugin/pkg/admission/limitranger).
	got := LimitRangerDefaults(pod("LimitRanger plugin set: cpu, memory request for container app; memory limit for container app; cpu request for init container setup"))
	app, setup := got["app"], got["setup"]
	if !app.Requests[corev1.ResourceCPU] || !app.Requests[corev1.ResourceMemory] || !app.Limits[corev1.ResourceMemory] || app.Limits[corev1.ResourceCPU] {
		t.Errorf("app = %+v", app)
	}
	if !setup.Requests[corev1.ResourceCPU] || len(setup.Limits) != 0 {
		t.Errorf("setup = %+v", setup)
	}
	if len(got) != 2 {
		t.Errorf("got %d containers, want 2: %+v", len(got), got)
	}

	for _, v := range []string{"", "something else entirely", "LimitRanger plugin set:"} {
		if got := LimitRangerDefaults(pod(v)); got != nil {
			t.Errorf("LimitRangerDefaults(%q) = %+v, want nil", v, got)
		}
	}
	if got := LimitRangerDefaults(&corev1.Pod{}); got != nil {
		t.Errorf("unannotated pod = %+v, want nil", got)
	}
	if got := LimitRangerDefaults(nil); got != nil {
		t.Errorf("nil pod = %+v, want nil", got)
	}
}
