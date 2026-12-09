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

package checks

// What holds an object that was deleted and is still there (#908).
//
// An object with metadata.deletionTimestamp set stays until its
// metadata.finalizers list is empty, and a Pod also until its kubelet
// confirms the containers are gone. "Stuck terminating" alone leaves
// an agent guessing between the two, and a force delete clears
// neither a finalizer nor a lost node. So every surface that reports
// such an object carries the same two raw facts, rendered here once:
// how long ago the deletion took effect and which finalizers remain,
// by their raw names, which identify the controller that should
// remove them.

import (
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// Detail keys of a deletion in progress.
const (
	DetailDeletingFor = "deleting_for"
	DetailFinalizers  = "finalizers"
)

// StuckDeletionAfter is how long an object may outlive its
// metadata.deletionTimestamp before lookout calls the deletion stuck.
// For a Pod the timestamp is the end of its grace period, after which
// the kubelet kills what is left, so a minute past it is not shutdown
// any longer; for other objects the timestamp is the delete itself,
// and a finalizer that has not run in a minute is not running.
const StuckDeletionAfter = time.Minute

// maxFinalizers caps finalizers=; past it the list ends +N more.
const maxFinalizers = 5

// DeletionFields renders deleting_for= and finalizers= for an object
// whose deletionTimestamp is deletion (zero: not being deleted, and
// nil is returned). finalizers= is omitted when none remain.
func DeletionFields(deletion time.Time, finalizers []string, now time.Time) []emit.Field {
	if deletion.IsZero() {
		return nil
	}
	out := []emit.Field{{Key: DetailDeletingFor, Value: DeletingFor(deletion, now)}}
	if f := FinalizerList(finalizers); f != "" {
		out = append(out, emit.Field{Key: DetailFinalizers, Value: f})
	}
	return out
}

// DeletionFieldsOf is DeletionFields for a typed object.
func DeletionFieldsOf(m metav1.Object, now time.Time) []emit.Field {
	dt := m.GetDeletionTimestamp()
	if dt == nil {
		return nil
	}
	return DeletionFields(dt.Time, m.GetFinalizers(), now)
}

// DeletionStuck reports whether an object deleted at deletion is still
// there StuckDeletionAfter later.
func DeletionStuck(deletion, now time.Time) bool {
	return !deletion.IsZero() && now.Sub(deletion) >= StuckDeletionAfter
}

// DeletingFor is how long ago deletion took effect, to the second; 0s
// while it is still ahead (a Pod inside its grace period).
func DeletingFor(deletion, now time.Time) string {
	d := now.Sub(deletion)
	if d < 0 {
		d = 0
	}
	return d.Truncate(time.Second).String()
}

// FinalizerList joins finalizer names, first maxFinalizers then +N
// more; empty when there are none.
func FinalizerList(finalizers []string) string {
	if len(finalizers) <= maxFinalizers {
		return strings.Join(finalizers, ",")
	}
	return strings.Join(finalizers[:maxFinalizers], ",") + ",+" + strconv.Itoa(len(finalizers)-maxFinalizers) + " more"
}

// unstructuredDeletion reads metadata.deletionTimestamp and
// metadata.finalizers off an unstructured object; a zero time when
// the object is not being deleted (or the timestamp does not parse).
func unstructuredDeletion(meta map[string]any) (time.Time, []string) {
	ts, _ := meta["deletionTimestamp"].(string)
	if ts == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, ts)
	if err != nil {
		return time.Time{}, nil
	}
	var fins []string
	if raw, ok := meta["finalizers"].([]any); ok {
		for _, f := range raw {
			if s, ok := f.(string); ok && s != "" {
				fins = append(fins, s)
			}
		}
	}
	return t, fins
}

// UnstructuredDeletionFields is DeletionFields for an unstructured
// object (its top-level map).
func UnstructuredDeletionFields(u map[string]any, now time.Time) []emit.Field {
	meta, _ := u["metadata"].(map[string]any)
	t, fins := unstructuredDeletion(meta)
	return DeletionFields(t, fins, now)
}
