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

// Neighbors being deleted, and the claims the pods mount (#908).
//
// The target's own deletion is on its spec.resource line and its
// pods' on pod.terminating; a radius neighbor being deleted carries
// the same two facts, deleting_for= and finalizers=, and is never
// folded into radius.healthy.
//
// The neighbor that matters most for a stuck StatefulSet ordinal is
// the PersistentVolumeClaim its pod mounts — a claim deleted while a
// pod still uses it waits on kubernetes.io/pvc-protection — and the
// List pass does not read claims (state.LoadCluster leaves them out on
// purpose: see pkg/checks/state/storage.go). Its graph still holds the
// pods' references to them, as nodes it never observed of a kind it
// claims to watch, so every claim read as radius.missing: "referenced
// but not observed", about a claim that exists. So when the target's
// pods mount claims, the bundle lists the namespace's claims itself,
// once, the way it reads LimitRanges only when a pod needs one.

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/kube"
)

// skippedClaims is the skipped= token for an unread claims List.
const skippedClaims = "persistentvolumeclaims"

const kindPVC = "PersistentVolumeClaim"

// deleting reports whether obj is an object with a deletionTimestamp.
func deleting(obj any) bool {
	m, ok := obj.(metav1.Object)
	return ok && m.GetDeletionTimestamp() != nil
}

// bundleClaims lists ns's PersistentVolumeClaims when one of pods
// mounts a claim (a persistentVolumeClaim volume, or a generic
// ephemeral volume's <pod>-<volume> claim). Nil, nil when none does.
func bundleClaims(ctx context.Context, client kubernetes.Interface, ns string, pods []*corev1.Pod) ([]corev1.PersistentVolumeClaim, error) {
	mounts := false
	for _, p := range pods {
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim != nil || v.Ephemeral != nil {
				mounts = true
			}
		}
	}
	if !mounts || ns == "" {
		return nil, nil
	}
	return kube.ListAllPages(ctx, func(ctx context.Context, o metav1.ListOptions) ([]corev1.PersistentVolumeClaim, string, error) {
		l, err := client.CoreV1().PersistentVolumeClaims(ns).List(ctx, o)
		if err != nil {
			return nil, "", fmt.Errorf("listing persistentvolumeclaims: %w", err)
		}
		return l.Items, l.Continue, nil
	})
}

// addClaims indexes claims beside the List pass's objects, for the
// deletion fields and the healthy-neighbor fold.
func addClaims(objects map[objKey]any, claims []corev1.PersistentVolumeClaim) {
	for i := range claims {
		c := &claims[i]
		objects[objKey{kindPVC, c.Namespace, c.Name}] = c
	}
}

// withClaims settles the radius section's claim neighbors against the
// claims read. claimsRead false (the List was refused or failed; the
// head's skipped= says so) makes each observed=unknown rather than
// missing; read, a claim that exists is an ordinary neighbor, and one
// that does not stays radius.missing — now a fact.
func withClaims(fs []emit.Finding, objects map[objKey]any, claimsRead bool) []emit.Finding {
	for i := range fs {
		f := &fs[i]
		if f.Kind != KindRadiusMissing || f.KindOfObject != kindPVC {
			continue
		}
		_, exists := objects[findingKey(*f)]
		if claimsRead && !exists {
			continue
		}
		f.Kind, f.Severity, f.Reason, f.Message = KindRadiusNeighbor, emit.SeverityInfo, "", ""
		if !claimsRead {
			f.Details = append(f.Details, emit.Field{Key: "observed", Value: "unknown"})
		}
	}
	return fs
}

// withDeletions appends deleting_for= and finalizers= to each radius
// neighbor whose object, in objects, is being deleted.
func withDeletions(fs []emit.Finding, objects map[objKey]any, now time.Time) []emit.Finding {
	for i := range fs {
		if fs[i].Kind != KindRadiusNeighbor {
			continue
		}
		m, ok := objects[findingKey(fs[i])].(metav1.Object)
		if !ok {
			continue
		}
		fs[i].Details = append(fs[i].Details, checks.DeletionFieldsOf(m, now)...)
	}
	return fs
}
