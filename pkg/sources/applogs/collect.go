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
	"bufio"
	"context"
	"errors"
	"hash/fnv"
	"io"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/go-steer/k8s-lookout/pkg/checks/logs"
)

// workloadRef identifies the unit a surge is about: the pod's top
// controller (a ReplicaSet's pods fold into their Deployment), or the
// pod itself when it has none.
type workloadRef struct {
	namespace, kind, name, uid string
}

func (r workloadRef) key() string { return r.namespace + "/" + r.kind + "/" + r.name }

// resolve finds a pod's workload. A ReplicaSet the cache cannot see
// (or that has no controller) is its own unit.
func (s *Source) resolve(pod *corev1.Pod) workloadRef {
	ref := metav1.GetControllerOf(pod)
	if ref == nil {
		return workloadRef{namespace: pod.Namespace, kind: "Pod", name: pod.Name, uid: string(pod.UID)}
	}
	out := workloadRef{namespace: pod.Namespace, kind: ref.Kind, name: ref.Name, uid: string(ref.UID)}
	if ref.Kind == "ReplicaSet" && s.rs != nil {
		if rs, err := s.rs.ReplicaSets(pod.Namespace).Get(ref.Name); err == nil && rs.UID == ref.UID {
			if top := metav1.GetControllerOf(rs); top != nil {
				out = workloadRef{namespace: pod.Namespace, kind: top.Kind, name: top.Name, uid: string(top.UID)}
			}
		}
	}
	return out
}

// eligible reports whether a pod's logs are worth reading: Running,
// not terminating, not a Job's, and with no container restart in the
// last RestartQuiet (crash loops have their own sources, and a
// restarting container's error burst is theirs to report).
func (s *Source) eligible(pod *corev1.Pod, now time.Time) bool {
	if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil || s.excludedNamespace(pod.Namespace) {
		return false
	}
	if ref := metav1.GetControllerOf(pod); ref != nil && ref.Kind == "Job" {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if t := cs.LastTerminationState.Terminated; t != nil && now.Sub(t.FinishedAt.Time) < s.cfg.RestartQuiet {
			return false
		}
		if cs.State.Running == nil {
			return false
		}
	}
	return true
}

func (s *Source) excludedNamespace(ns string) bool {
	if slices.Contains(s.cfg.ExcludeNamespaces, ns) {
		return true
	}
	for _, p := range s.cfg.ExcludeNamespacePrefixes {
		if strings.HasPrefix(ns, p) {
			return true
		}
	}
	return false
}

// containers lists the pod's regular containers worth reading, in spec
// order, without the mesh sidecars.
func (s *Source) containers(pod *corev1.Pod) []string {
	var out []string
	for _, c := range pod.Spec.Containers {
		if !slices.Contains(s.cfg.SkipContainers, c.Name) {
			out = append(out, c.Name)
		}
	}
	return out
}

// group is one workload's readable pods in one cycle.
type group struct {
	ref     workloadRef
	pods    []*corev1.Pod // sorted by name, for a stable rotation
	focused bool          // a pod created within FocusWindow
}

// inCache is what the pod cache held at a cycle, eligible or not: the
// pods whose cursors to keep and the workloads that still exist.
type inCache struct {
	pods      map[types.UID]bool
	workloads map[string]bool
}

// groups builds the cycle's eligible workloads from the pod cache.
func (s *Source) groups(now time.Time) ([]*group, *inCache, error) {
	pods, err := s.pods.List(labels.Everything())
	if err != nil {
		return nil, nil, err
	}
	live := &inCache{pods: map[types.UID]bool{}, workloads: map[string]bool{}}
	byKey := map[string]*group{}
	for _, p := range pods {
		live.pods[p.UID] = true
		if s.excludedNamespace(p.Namespace) {
			continue
		}
		ref := s.resolve(p)
		live.workloads[ref.key()] = true
		if !s.eligible(p, now) || len(s.containers(p)) == 0 {
			continue
		}
		g := byKey[ref.key()]
		if g == nil {
			g = &group{ref: ref}
			byKey[ref.key()] = g
		}
		g.pods = append(g.pods, p)
		if now.Sub(p.CreationTimestamp.Time) < s.cfg.FocusWindow {
			g.focused = true
		}
	}
	out := make([]*group, 0, len(byKey))
	for _, g := range byKey {
		slices.SortFunc(g.pods, func(a, b *corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
		out = append(out, g)
	}
	return out, live, nil
}

// read is one planned log request.
type read struct {
	w         *workload
	pod       *corev1.Pod
	container string
}

// streamKey identifies one container log stream for its cursor.
type streamKey struct {
	pod       types.UID
	container string
}

// cursor is where the last read of a stream stopped: the newest
// kubelet timestamp seen and the hashes of the lines at exactly that
// timestamp. sinceTime has one-second resolution, so the next read
// starts at the cursor's second and repeats its lines; these drop.
type cursor struct {
	last   time.Time
	hashes []uint64
}

// maxLineBytes caps one line: a longer one is classified on its first
// maxLineBytes (the kubelet timestamp and level lead the line) and the
// rest is discarded, so the cursor still moves past it.
const maxLineBytes = 64 << 10

// fetch reads one stream since its cursor and returns the classified
// lines, newest-cursor updated. It never buffers the whole stream.
func (s *Source) fetch(ctx context.Context, rd read, now time.Time) ([]logs.LineInfo, cursor, int, error) {
	key := streamKey{rd.pod.UID, rd.container}
	s.mu.Lock()
	cur, seen := s.cursors[key]
	s.mu.Unlock()

	opts := &corev1.PodLogOptions{
		Container:  rd.container,
		Timestamps: true,
		TailLines:  &s.cfg.TailLines,
		LimitBytes: &s.cfg.LimitBytes,
	}
	if seen && !cur.last.IsZero() {
		t := metav1.NewTime(cur.last)
		opts.SinceTime = &t
	} else {
		// First read: backfill the baseline and window, or the pod's
		// whole life if it is younger.
		back := s.cfg.Baseline + s.cfg.Window
		if age := now.Sub(rd.pod.CreationTimestamp.Time); age > 0 && age < back {
			back = age + time.Minute
		}
		secs := int64(back / time.Second)
		opts.SinceSeconds = &secs
	}

	ctx, cancel := context.WithTimeout(ctx, s.cfg.RequestTimeout)
	defer cancel()
	rc, err := s.getter.Stream(ctx, rd.pod.Namespace, rd.pod.Name, opts)
	if err != nil {
		return nil, cur, 0, err
	}
	defer func() { _ = rc.Close() }()

	br := bufio.NewReaderSize(rc, 16<<10)
	var out []logs.LineInfo
	bytesRead := 0
	next := cur
	var readErr error
	for {
		raw, n, err := readLine(br)
		bytesRead += n
		if err != nil {
			if !errors.Is(err, io.EOF) {
				readErr = err
			}
			if raw == "" {
				break
			}
		}
		li := logs.ClassifyLine(raw)
		if li.Time.IsZero() {
			continue // no kubelet timestamp: cannot bucket or de-duplicate
		}
		h := lineHash(raw)
		if seen && (li.Time.Before(cur.last) || (li.Time.Equal(cur.last) && slices.Contains(cur.hashes, h))) {
			continue
		}
		switch {
		case li.Time.After(next.last):
			next = cursor{last: li.Time, hashes: []uint64{h}}
		case li.Time.Equal(next.last) && len(next.hashes) < 64:
			next.hashes = append(next.hashes, h)
		}
		out = append(out, li)
		if err != nil {
			break
		}
	}
	// A cut stream still counts what it delivered.
	return out, next, bytesRead, readErr
}

// readLine returns the next line without its newline, keeping at most
// maxLineBytes of it and discarding the rest. n is the bytes consumed.
// At the end of the stream it returns the final unterminated line, if
// any, with io.EOF.
func readLine(br *bufio.Reader) (string, int, error) {
	var buf []byte
	n := 0
	for {
		chunk, err := br.ReadSlice('\n')
		n += len(chunk)
		if room := maxLineBytes - len(buf); room > 0 {
			buf = append(buf, chunk[:min(len(chunk), room)]...)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		line := strings.TrimRight(string(buf), "\r\n")
		return line, n, err
	}
}

func lineHash(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}
