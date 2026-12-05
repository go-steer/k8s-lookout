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

package state

import (
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/graph"
)

// Via values of a DependencyRef: how a workload's pods reach the
// ConfigMap or Secret. They are the spellings `state edges` already
// uses on its findings' via= and the reference walk's objRef.via.
const (
	ViaEnv             = "env"
	ViaEnvFrom         = "envFrom"
	ViaVolume          = "volume"
	ViaImagePullSecret = "imagePullSecret"
)

// DependencyRef is one ConfigMap or Secret a workload's pods depend
// on, and how (#881). Names only — the reference, never the payload.
type DependencyRef struct {
	Kind      graph.NodeKind // KindConfigMap or KindSecret
	Namespace string
	Name      string
	// Via is env, envFrom, volume or imagePullSecret.
	Via string
	// ServiceAccount is set on an imagePullSecret the pods inherit
	// from their ServiceAccount rather than name in their own spec.
	ServiceAccount string
}

// DependencyRefs lists the ConfigMaps and Secrets wl's pods reference,
// deduplicated by (kind, name, via, service account) in first-seen
// order: env and envFrom references, volumes (projected sources
// included), and imagePullSecrets — the pod spec's own and the ones
// the ServiceAccount contributes.
//
// It is the reference walk `state edges` validates (podRefs and
// pullSecretSources), exposed so a renderer can say HOW a neighbor is
// reached without re-deriving it. The topology graph cannot answer
// that: it records env and volume references alike as one Mounts edge,
// and imagePullSecrets not at all (a pod pulls with a Secret; it does
// not depend on it at runtime, and edging every pod of a namespace to
// one shared registry Secret would make them all lateral co-tenants).
//
// A workload with no pods (scaled to zero, or never scheduled) is read
// from its pod template.
func (c *Cluster) DependencyRefs(wl emit.WorkloadRef) ([]DependencyRef, error) {
	pods, err := c.WorkloadPods(wl)
	if err != nil {
		return nil, err
	}
	refPods := pods
	if len(refPods) == 0 {
		if tpl := podTemplateOf(c.WorkloadObject(wl)); tpl != nil {
			refPods = []*corev1.Pod{{ObjectMeta: tpl.ObjectMeta, Spec: tpl.Spec}}
		}
	}

	type dedup struct {
		kind          graph.NodeKind
		name, via, sa string
	}
	seen := map[dedup]bool{}
	var out []DependencyRef
	add := func(r DependencyRef) {
		k := dedup{r.Kind, r.Name, r.Via, r.ServiceAccount}
		if r.Name == "" || seen[k] {
			return
		}
		seen[k] = true
		out = append(out, r)
	}
	for _, p := range refPods {
		for _, r := range podRefs(p) {
			add(DependencyRef{Kind: r.kind, Namespace: wl.Namespace, Name: r.name, Via: r.via})
		}
	}
	order, _ := pullSecretSources(c.ix, pods, wl)
	for _, s := range order {
		add(DependencyRef{Kind: graph.KindSecret, Namespace: wl.Namespace, Name: s.secret,
			Via: ViaImagePullSecret, ServiceAccount: s.serviceAccount})
	}
	return out, nil
}

// podTemplateOf returns the pod template of a workload controller
// object, nil for anything else.
func podTemplateOf(obj any) *corev1.PodTemplateSpec {
	switch o := obj.(type) {
	case *appsv1.Deployment:
		return &o.Spec.Template
	case *appsv1.ReplicaSet:
		return &o.Spec.Template
	case *appsv1.StatefulSet:
		return &o.Spec.Template
	case *appsv1.DaemonSet:
		return &o.Spec.Template
	case *batchv1.Job:
		return &o.Spec.Template
	case *batchv1.CronJob:
		return &o.Spec.JobTemplate.Spec.Template
	}
	return nil
}
