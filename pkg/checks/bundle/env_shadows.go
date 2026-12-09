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
	"slices"

	corev1 "k8s.io/api/core/v1"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// withEnvShadows completes env_shadows on each spec.container finding
// (#910). The spec renderer alone sees only the target object, so it
// reports duplicate env entries; the bundle's List pass also holds the
// namespace's ConfigMaps and Secrets (key names only, values trimmed
// at List time), so here an envFrom source's keys join in: an env
// entry over a ConfigMap or Secret key, and one envFrom source over
// another. A source whose kind's List was refused contributes nothing
// (the head's skipped= names the gap); a container whose variables
// are each set once carries no field.
func withEnvShadows(specFs []emit.Finding, wl emit.WorkloadRef, obj any, cluster *state.Cluster) []emit.Finding {
	podSpec := podSpecOf(obj)
	if podSpec == nil {
		return specFs
	}
	keys := func(kind, name string) ([]string, bool) {
		return cluster.EnvFromKeys(kind, wl.Namespace, name)
	}
	for i := range specFs {
		f := &specFs[i]
		if f.Kind != "spec.container" {
			continue
		}
		c := specContainer(podSpec, specDetail(*f, "container"), specDetail(*f, "init") == "true")
		if c == nil || len(c.EnvFrom) == 0 {
			continue // nothing to add to the renderer's own answer
		}
		setDetailAfter(f, "env_shadows", checks.EnvShadows(containerEnvNames(c), containerEnvSources(c), keys), "env_from")
	}
	return specFs
}

func containerEnvNames(c *corev1.Container) []string {
	out := make([]string, 0, len(c.Env))
	for i := range c.Env {
		out = append(out, c.Env[i].Name)
	}
	return out
}

func containerEnvSources(c *corev1.Container) []checks.EnvSource {
	var out []checks.EnvSource
	for i := range c.EnvFrom {
		e := &c.EnvFrom[i]
		switch {
		case e.ConfigMapRef != nil:
			out = append(out, checks.EnvSource{Kind: "ConfigMap", Name: e.ConfigMapRef.Name, Prefix: e.Prefix})
		case e.SecretRef != nil:
			out = append(out, checks.EnvSource{Kind: "Secret", Name: e.SecretRef.Name, Prefix: e.Prefix})
		}
	}
	return out
}

// setDetailAfter sets key to value on f: in place when f has the key,
// else right after the detail named after (appended when f has no such
// detail). An empty value removes the key.
func setDetailAfter(f *emit.Finding, key, value, after string) {
	if i := slices.IndexFunc(f.Details, func(d emit.Field) bool { return d.Key == key }); i >= 0 {
		if value == "" {
			f.Details = slices.Delete(f.Details, i, i+1)
		} else {
			f.Details[i].Value = value
		}
		return
	}
	if value == "" {
		return
	}
	at := len(f.Details)
	if i := slices.IndexFunc(f.Details, func(d emit.Field) bool { return d.Key == after }); i >= 0 {
		at = i + 1
	}
	f.Details = slices.Insert(f.Details, at, emit.Field{Key: key, Value: value})
}
