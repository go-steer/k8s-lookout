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

package bundle

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// rootCAConfigMap is the cluster CA bundle the admission controller
// projects into every pod's token volume: public, identical
// everywhere, never the answer.
const rootCAConfigMap = "kube-root-ca.crt"

// withConfigData appends a spec.config_data line per data key of each
// ConfigMap the target's pod template uses — through a volume (plain
// or projected), envFrom, or an env configMapKeyRef — so the spec
// section carries what the config says, not just its name: a bind
// address, an index list, a feature flag is read in the same call.
// The List pass keeps ConfigMap keys only (trimEdgeConfigMap), so each
// one is read with a Get. A ConfigMap whose kind the List pass did not
// read (--lists, or refused) is not fetched; a missing one is the
// edges section's finding; a refused Get adds nothing. Values are
// masked as `triage spec` masks them (checks.KindConfigData).
func withConfigData(ctx context.Context, client kubernetes.Interface, specFs []emit.Finding, wl emit.WorkloadRef, obj any, cluster *state.Cluster, now time.Time) ([]emit.Finding, error) {
	podSpec := podSpecOf(obj)
	if podSpec == nil {
		return specFs, nil
	}
	for _, name := range configMapRefs(podSpec) {
		if _, read := cluster.EnvFromKeys("ConfigMap", wl.Namespace, name); !read {
			return specFs, nil // one answer for the whole kind
		}
		cm, err := client.CoreV1().ConfigMaps(wl.Namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		fs, err := checks.SpecFindingsAt(now, "ConfigMap", wl.Namespace, name, cm)
		if err != nil {
			return nil, err
		}
		for _, f := range fs {
			if f.Kind == checks.KindConfigData {
				specFs = append(specFs, f)
			}
		}
	}
	return specFs, nil
}

// configMapRefs lists the ConfigMaps a pod spec uses, first use first,
// each once: volumes, then each container's (init containers first)
// envFrom and env references.
func configMapRefs(ps *corev1.PodSpec) []string {
	var out []string
	seen := map[string]bool{}
	add := func(name string) {
		if name != "" && name != rootCAConfigMap && !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	for _, v := range ps.Volumes {
		if v.ConfigMap != nil {
			add(v.ConfigMap.Name)
		}
		if v.Projected != nil {
			for _, src := range v.Projected.Sources {
				if src.ConfigMap != nil {
					add(src.ConfigMap.Name)
				}
			}
		}
	}
	containers := append(append([]corev1.Container{}, ps.InitContainers...), ps.Containers...)
	for _, c := range containers {
		for _, e := range c.EnvFrom {
			if e.ConfigMapRef != nil {
				add(e.ConfigMapRef.Name)
			}
		}
		for _, e := range c.Env {
			if e.ValueFrom != nil && e.ValueFrom.ConfigMapKeyRef != nil {
				add(e.ValueFrom.ConfigMapKeyRef.Name)
			}
		}
	}
	return out
}
