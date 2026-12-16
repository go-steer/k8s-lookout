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

// Package k8sevents is the first signal source (DESIGN.md §7.2): the
// core/v1 Event informer behind the pkg/sources.Source interface. It
// emits kind=k8s-event Signals per the configured Reason allow-list;
// filter/dedup/inject stay in the shared pipeline downstream.
//
// # The initial LIST is dropped, not replayed
//
// Like every informer-backed source, this one is armed only after the
// initial LIST drains: handlers check armed and emit nothing before
// the flip. What is different here is what happens to the objects in
// that first batch — nothing at all.
//
// The level-triggered sources (objectstate, capacity, gateway, …)
// record state while unarmed and can therefore report a pre-existing
// *sustained* failure the moment they arm: a Deployment that was
// already stalled before the sentinel started is still stalled after.
// Events have no such property. An Event is a point-in-time record of
// something that happened, possibly an hour ago, possibly already
// resolved — there is nothing to sustain and nothing to re-judge. So
// every Event already in etcd at startup is dropped on the floor.
//
// Emitting them instead is not merely noisy, it is wrong: a restart
// would manufacture an incident storm out of history, the dedup
// window would key on stale FirstSeen/LastSeen carried into a fresh
// process, and a crashlooping sentinel would amplify itself once per
// restart for the length of the cluster's event TTL.
package k8sevents

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/go-steer/k8s-lookout/pkg/engine"
	"github.com/go-steer/k8s-lookout/pkg/sources"
)

// Name is the stable source name (§7.2 table) used in the signal
// schema and config.
const Name = "k8s-events"

// DefaultEventReasons lists real Kubernetes core/v1 Event.Reason tokens
// emitted by kubelet, kube-scheduler, and cluster-autoscaler for actionable
// failures. Container status reason strings (OOMKilled, CrashLoopBackOff,
// ErrImagePull, ImagePullBackOff) are intentionally omitted here: kubelet
// records those on PodStatus.ContainerStatuses while emitting Event.Reason
// values of "BackOff", "Failed", or "Killing", which CanonicalReasonForEvent
// maps onto canonical reason classes.
var DefaultEventReasons = []string{
	"BackOff",
	"Failed",
	"FailedScheduling",
	"Unhealthy",
	"Killing",
	"FailedMount",
	"FailedAttachVolume",
	"NetworkNotReady",
	"FailedCreatePodSandBox",
	"Evicted",
	"OOMKilling",
	"NodeNotReady",
	"Rebooted",
	"FailedScaleUp",
}

// Source wires a client-go informer for core/v1.Events into the
// sentinel pipeline. On Add (new event object) and Update (event
// count bump), the handler converts the *corev1.Event to a Signal and
// hands it to emit.
//
// The pipeline decides whether to filter/dedup/inject — the source
// itself is just the informer boilerplate plus the Event → Signal
// conversion.
type Source struct {
	client       kubernetes.Interface
	resyncPeriod time.Duration
	// factory, when set via WithFactory, is the externally owned
	// shared informer factory (§6.3: one informer set serves the
	// sentinel's sources and the graph).
	factory informers.SharedInformerFactory
	// resolveOwners / resolveReplicaSets are set by
	// WithOwnerResolution; Run turns them into owners.
	resolveOwners      bool
	resolveReplicaSets bool
	// owners fills ControllerRef on pod events (owner.go); nil when
	// owner resolution is off. Set in Run, before the handler can fire.
	owners *ownerResolver
	// startupGrace, set via WithStartupGrace, is the probe warm-up
	// window (warmup.go); 0 disables the check.
	startupGrace time.Duration
	// allowed, when non-empty via WithReasons, restricts emitted events
	// to matching canonical or raw Event.Reason values.
	allowed map[string]bool

	mu sync.Mutex
	// armed flips true once the informer's initial LIST has drained.
	// Handlers emit only when armed; unlike the level-triggered
	// sources they record nothing while unarmed, because a
	// point-in-time Event has no state to carry forward (see the
	// package comment).
	armed bool
}

// New constructs the source. resyncPeriod == 0 disables the periodic
// resync (informer only fires on real API events); non-zero values
// re-fire every registered event through the handler at that cadence
// — usually not what you want, so callers pass 0.
func New(client kubernetes.Interface, resyncPeriod time.Duration) *Source {
	return &Source{client: client, resyncPeriod: resyncPeriod}
}

// Name implements sources.Source.
func (s *Source) Name() string { return Name }

// Scope implements sources.Source. The Event informer lists and
// watches events across all namespaces (namespace filtering happens
// downstream in the engine filter), so the source needs cluster-wide
// RBAC.
func (s *Source) Scope() sources.Scope { return sources.ScopeCluster }

// WithFactory directs Run to register its informer on an externally
// owned shared factory (§6.3) instead of building a private one. Call
// before Run; nil is ignored.
//
// A non-zero resyncPeriod is honored over the shared factory: resync is
// a per-factory property, so riding a factory built with a different
// period would silently drop the cadence the caller asked for. Both
// in-tree call sites pass 0, so they share.
func (s *Source) WithFactory(f informers.SharedInformerFactory) {
	if f != nil && s.resyncPeriod == 0 {
		s.factory = f
	}
}

// WithStartupGrace sets the probe warm-up window (warmup.go): a
// readiness or startup probe failure from a container not Ready since
// it started, inside d of that start, is marked Signal.ProbeWarmup for
// the filter to drop. Needs owner resolution (the pod cache); 0
// disables it.
func (s *Source) WithStartupGrace(d time.Duration) { s.startupGrace = d }

// WithReasons restricts emitted events to the given raw or canonical
// reason classes. Both raw reasons and their canonical equivalents
// (engine.CanonicalReason) are indexed, and incoming events are
// canonicalized via engine.CanonicalReasonForEvent BEFORE matching.
func (s *Source) WithReasons(reasons []string) {
	if len(reasons) == 0 {
		s.allowed = nil
		return
	}
	allowed := make(map[string]bool, len(reasons)*2)
	for _, r := range reasons {
		if r == "" {
			continue
		}
		allowed[r] = true
		allowed[engine.CanonicalReason(r)] = true
	}
	s.allowed = allowed
}

func (s *Source) allows(ev *corev1.Event) bool {
	if len(s.allowed) == 0 {
		return true
	}
	canon := engine.CanonicalReasonForEvent(ev.Reason, ev.Message)
	return s.allowed[canon] || s.allowed[ev.Reason]
}

// WithOwnerResolution makes Run fill ControllerRef on pod events
// from the pod informer cache — and, when replicaSets is true, walk a
// ReplicaSet owner up to its Deployment through the ReplicaSet cache
// (owner.go, issue #583). Call before Run.
//
// Off by default and deliberately NOT part of RequiredAccess: the
// owner is context, not the signal, so a deployment that cannot list
// pods still runs this source — the composition root probes the
// grants and enables only what they allow, so no informer is ever
// started on a denied resource. On the shared factory both informers
// are ones other consumers (object-state, rollout, the graph feed, the
// §7.4 pod observer) already run, so this adds no LIST+WATCH stream
// in the usual configuration.
//
// Arming does not wait for these caches: holding the arm gate would
// drop the Event watch traffic that arrives meanwhile. An event seen
// before the pod cache syncs just carries no owner.
func (s *Source) WithOwnerResolution(replicaSets bool) {
	s.resolveOwners = true
	s.resolveReplicaSets = replicaSets
}

// RequiredAccess implements sources.AccessDeclarer (§11): the
// informer's initial List plus the Watch it maintains. Matches the
// shipped ClusterRole in deploy/12-clusterrole-watcher.yaml.
func (s *Source) RequiredAccess() []sources.Requirement {
	return []sources.Requirement{
		{Resource: "events", Verb: "list"},
		{Resource: "events", Verb: "watch"},
	}
}

// Run implements sources.Source: starts the informer + handler
// goroutines and blocks until ctx is cancelled. Returns any startup
// error (e.g., initial list failure); shutdown-path errors are logged
// but not returned so callers can distinguish "startup failed,
// restart me" from "clean shutdown."
func (s *Source) Run(ctx context.Context, emit func(sources.Signal)) error {
	ae := sources.NewAsyncEmitter(ctx, emit, 0)
	defer ae.Close()
	emit = ae.Emit

	factory, owned := s.factory, false
	if factory == nil {
		factory = informers.NewSharedInformerFactory(s.client, s.resyncPeriod)
		owned = true
	}
	if s.resolveOwners {
		// Listers register their informers on the factory; Start
		// below runs them (a no-op for ones already running).
		pods := factory.Core().V1().Pods()
		s.owners = &ownerResolver{pods: pods.Lister(), podsSynced: pods.Informer().HasSynced}
		if s.resolveReplicaSets {
			s.owners.replicaSets = factory.Apps().V1().ReplicaSets().Lister()
		}
	}
	eventInformer := factory.Core().V1().Events().Informer()

	handler, err := eventInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			ev, ok := obj.(*corev1.Event)
			if !ok {
				log.Printf("k8s-events: unexpected object type on Add: %T", obj)
				return
			}
			// The initial LIST arrives as Adds. Dropping them is
			// the point of the gate, not a side effect of it.
			if !s.HasSynced() || !s.allows(ev) {
				return
			}
			emit(s.toSignal(ev))
		},
		UpdateFunc: func(oldObj, newObj any) {
			// Update fires when the k8s API bumps the Event's
			// Count / LastTimestamp (kubelet reports a repeat).
			// We treat each update as another observation so
			// persistent failures continue to feed the dedup
			// window's LastSeen bump.
			ev, ok := newObj.(*corev1.Event)
			if !ok {
				log.Printf("k8s-events: unexpected object type on Update: %T", newObj)
				return
			}
			if old, ok := oldObj.(*corev1.Event); ok && unchanged(old, ev) {
				return
			}
			if !s.HasSynced() || !s.allows(ev) {
				return
			}
			emit(s.toSignal(ev))
		},
		// No DeleteFunc — event deletion is not a signal we care
		// about; the underlying incident may or may not be
		// resolved and we don't want to trigger investigations
		// on tombstones.
	})
	if err != nil {
		return fmt.Errorf("k8s-events: register event handler: %w", err)
	}
	sources.InstallInformerErrorHandler()

	factory.Start(ctx.Done())
	if owned {
		// Only the owner shuts a factory down: Shutdown blocks until
		// every handler goroutine exits, and on a shared factory those
		// belong to other sources and the graph feed (§6.3). See the
		// same guard in the other informer-backed sources.
		defer factory.Shutdown()
	}
	// WaitForCacheSync blocks until the initial list is done —
	// without this, the first N events after startup would
	// arrive without their prior Count/LastTimestamp, breaking
	// the dedup logic.
	if !cache.WaitForCacheSync(ctx.Done(), handler.HasSynced) {
		return fmt.Errorf("k8s-events: cache sync failed (informer stopped before initial list completed)")
	}
	// handler.HasSynced is per-handler: it goes true only once the
	// initial batch has been delivered to *this* handler, so arming
	// here cannot drop a watch event that arrived after the LIST.
	s.arm()
	<-ctx.Done()
	return nil
}

// unchanged reports an Update that carries no change: a periodic resync,
// or a relist (the reflector's Replace after a watch expires) handing back
// an Event the cache already holds at the same ResourceVersion. Every real
// write bumps the ResourceVersion, so this drops only re-deliveries. They
// used to reach the dispatcher as observations, and after the incident
// had resolved, as a new incident (issue #816). The dedup cache's replay
// test is the second line; this keeps the re-deliveries from costing a
// pipeline pass at all. An empty ResourceVersion (fake clients) is never
// treated as unchanged.
func unchanged(old, ev *corev1.Event) bool {
	return old.ResourceVersion != "" && old.ResourceVersion == ev.ResourceVersion
}

// arm enables emission — called once, after the initial LIST drains.
func (s *Source) arm() {
	s.mu.Lock()
	s.armed = true
	s.mu.Unlock()
}

// HasSynced reports whether handlers may emit — the initial LIST has
// drained and the source is armed. It also implements
// sources.SyncReporter, so the sentinel's /readyz probe is not ready
// until this source is watching rather than listing.
func (s *Source) HasSynced() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.armed
}

// toSignal converts a *corev1.Event to the pipeline Signal: the
// frozen kind=k8s-event with the TriageEvent core populated from the
// event. Severity is critical — the §7.7 default for k8s-event, i.e.
// today's per-incident routing. Cluster/Zone/Fingerprint are left
// empty for the pipeline to stamp (the source doesn't know the
// deployment's identity). ControllerRef is filled from the informer
// caches when owner resolution is on (owner.go); it is not a
// fingerprint input, so the fingerprint is the same either way.
func (s *Source) toSignal(ev *corev1.Event) engine.Signal {
	te := toTriageEvent(ev)
	te.ControllerRef = s.owners.controllerRef(ev)
	return engine.Signal{
		Kind:          engine.KindK8sEvent,
		Source:        engine.SourceSentinel,
		Severity:      engine.SeverityCritical,
		TriageEvent:   te,
		ProbeWarmup:   s.owners.probeWarmup(ev, te.LastSeen, s.startupGrace),
		ProbeShutdown: s.owners.probeShutdown(ev, s.startupGrace),
	}
}

// toTriageEvent flattens a *corev1.Event to the internal payload
// shape. Legacy core/v1 fields (Count, FirstTimestamp, LastTimestamp)
// win when set; events.k8s.io/v1 emitters (upstream and GKE 1.37
// schedulers — issue #833) populate EventTime on occurrence #1
// (Series == nil → count 1) and Series.{Count,LastObservedTime} from
// occurrence #2 onward.
func toTriageEvent(ev *corev1.Event) engine.TriageEvent {
	first := ev.FirstTimestamp.Time
	if first.IsZero() {
		first = ev.EventTime.Time
	}
	if first.IsZero() {
		first = ev.CreationTimestamp.Time
	}
	count := max(int(ev.Count), 0)
	last := ev.LastTimestamp.Time
	if ev.Series != nil {
		if count == 0 && ev.Series.Count > 0 {
			count = int(ev.Series.Count)
		}
		if last.IsZero() {
			last = ev.Series.LastObservedTime.Time
		}
	}
	if count == 0 && !ev.EventTime.IsZero() {
		count = 1 // first occurrence of a series (Series is nil until occurrence #2)
	}
	if last.IsZero() {
		last = ev.EventTime.Time
	}
	if last.IsZero() {
		last = ev.CreationTimestamp.Time
	}

	// The event references its target via InvolvedObject.
	// InvolvedObject.UID is what we key dedup on.
	uid := string(ev.InvolvedObject.UID)

	return engine.TriageEvent{
		Key: engine.EventKey{
			UID:    uid,
			Reason: ev.Reason,
		},
		Namespace:     ev.InvolvedObject.Namespace,
		KindOfObject:  ev.InvolvedObject.Kind,
		Name:          ev.InvolvedObject.Name,
		Container:     ev.InvolvedObject.FieldPath,
		Message:       truncateMessage(ev.Message),
		FirstSeen:     first,
		LastSeen:      last,
		ControllerRef: "", // needs the pod, which the Event does not carry: Source.toSignal fills it (owner.go)
		Node:          nodeFromSource(ev),
		Labels:        labelsFromMeta(ev.ObjectMeta),
		Count:         count,
		Type:          ev.Type,
	}
}

// truncateMessage caps the payload's message field. K8s event
// messages are supposed to be small but we've seen kubelet emit
// multi-KB stack traces; playbook skills don't need more than a
// few hundred bytes to categorize.
func truncateMessage(msg string) string {
	const max = 2048
	if len(msg) <= max {
		return msg
	}
	return msg[:max] + "... [truncated by lookout]"
}

// nodeFromSource pulls the node name out of an Event's Source or
// ReportingController fields, whichever the API server populated.
func nodeFromSource(ev *corev1.Event) string {
	if ev.Source.Host != "" {
		return ev.Source.Host
	}
	if ev.ReportingInstance != "" {
		return ev.ReportingInstance
	}
	return ""
}

// labelsFromMeta returns a shallow copy of the event's own labels
// (not the involved object's — that would require an extra API
// call). Empty when no labels are set.
func labelsFromMeta(m metav1.ObjectMeta) map[string]string {
	if len(m.Labels) == 0 {
		return nil
	}
	out := make(map[string]string, len(m.Labels))
	for k, v := range m.Labels {
		out[k] = v
	}
	return out
}
