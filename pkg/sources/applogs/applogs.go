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

// Package applogs is the app-logs signal source (issue #950): a
// workload whose application error share jumps above its own baseline,
// read from pod logs through the kubelet.
//
// It exists for the fault class nothing structured sees. In the blind
// ho5 eval on GKE, 5 of 12 faults opened no sentinel session at all:
// pods stayed Running and Ready, nothing restarted, no Event fired, and
// the only evidence was application errors (504s, 429s, 401s,
// timeouts). DESIGN §10.1's "never the text log" rejects parsing a log
// whose facts three structured sources already carry. Application
// request failures have no structured in-cluster equivalent, so that
// rule does not cover this source, and its spirit is kept: system
// namespaces are excluded, so the source never duplicates one.
//
// Opt-in (not in --sources=auto) and critical: a surge opens its own
// session with the workload's bundle. In the watch-path eval the
// bundle, not the alert text, carried the cause: the quoted errors
// name the dependency the workload called (a 429, a deadline), and
// agents given only the text blamed it. --severity
// applogs.error_surge=warning sends the signal to the watchboard digest
// instead.
//
// # Detection (ErrorRateJump)
//
// Per workload (a pod's top controller; a bare pod is its own unit),
// one-minute buckets of (lines, error lines) by kubelet timestamp over
// Baseline + Window (30m + 8m). Error lines are a guessed ERROR/FATAL
// level or an API authorization denial (pkg/checks/logs.ClassifyLine);
// probe-noise lines are not counted. Fires when:
//
//   - armed: at least MinBaseline of baseline minutes with lines, at
//     least MinBaselineLines baseline lines, and a baseline error share
//     r_B below ChronicShare (a workload that errors from its first
//     line, or always, never arms);
//   - at least MinElevated elevated minutes in the window, spanning at
//     least MinSpan, with at least MinWindowErrors errors. A minute is
//     elevated with at least ElevatedMinErrors errors and a share of at
//     least max(r_B + ElevatedLift, ElevatedFactor × r_B).
//
// Latched; cleared after ClearAfter with no elevated minute, which is
// also the §7.4 clearance.
//
// # Collection on a request budget
//
// GET pods/{p}/log?timestamps=true&sinceTime=<cursor>&tailLines=…
// &limitBytes=…, one pod per workload per read, rotating across
// replicas. The budget is a request rate (QPS), not a workload count:
// every interval the source plans at most QPS × Interval reads.
// Workloads with a pod created in the last FocusWindow (a rollout, a
// scale-up, a restart) are read first, then the rest in least-recently
// read order. On a small cluster every workload is read every
// interval; on a large one the rotation period grows, and is exported
// (Stats.RotationSeconds) so the detection latency is visible rather
// than implied. A first read backfills the pod's window, so a sentinel
// restart re-arms within a cycle (a fault already running then looks
// chronic and does not fire). Eligible pods come from the shared pod
// informer; the source adds no watch.
//
// # Untrusted text (§7.8)
//
// Logs are the most attacker-controlled text lookout reads. Only
// masked templates (variable tokens replaced) leave the source, at most
// three, each at most 160 bytes, quoted as data and passed through
// emit.MaskString. Raw lines are never stored or emitted.
package applogs

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/flowcontrol"

	"github.com/go-steer/k8s-lookout/pkg/checks/logs"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/engine"
	"github.com/go-steer/k8s-lookout/pkg/sources"
)

// Name is the stable source name used in --sources.
const Name = "app-logs"

// KindErrorSurge is the source's signal kind. APPEND-ONLY, like every
// source kind: playbooks and fleet consumers match on it.
const KindErrorSurge = "applogs.error_surge"

// ReasonErrorRateJump is the P1 detector's dedup/fingerprint reason.
const ReasonErrorRateJump = "error_rate_jump"

// Config are the source's settings. Zero values take the defaults.
type Config struct {
	// Interval is the planning cycle (--app-logs-interval). Default 60s.
	Interval time.Duration
	// Window is the evaluation window (--app-logs-window). Default 8m.
	Window time.Duration
	// Baseline is the history before the window that sets a
	// workload's normal error share. Default 30m.
	Baseline time.Duration
	// MinBaseline is the minimum baseline minutes with lines before a
	// workload can fire (--app-logs-min-baseline). Default 3m.
	MinBaseline time.Duration
	// QPS is the whole request budget (--app-logs-qps). Default 20.
	QPS float64
	// Workers is the number of concurrent log reads. Default: QPS,
	// between 4 and 64, so reads up to a second slow still fill the
	// budget.
	Workers int
	// RequestTimeout bounds one log read. Default 10s.
	RequestTimeout time.Duration
	// TailLines and LimitBytes cap one read; the newest lines are
	// kept, and ratios survive the cut. Defaults 1000 and 256 KiB.
	TailLines  int64
	LimitBytes int64
	// FocusWindow is how long a newly created pod puts its workload
	// at the front of the queue. Default 15m.
	FocusWindow time.Duration
	// RestartQuiet skips pods with a container restart this recent.
	// Default 10m.
	RestartQuiet time.Duration
	// StateTTL drops a workload's state after this long without a
	// readable pod. Default 1h.
	StateTTL time.Duration

	// ExcludeNamespaces and ExcludeNamespacePrefixes are never read:
	// system namespaces by default, plus the sentinel's own.
	ExcludeNamespaces        []string
	ExcludeNamespacePrefixes []string
	// SkipContainers are mesh sidecars whose logs describe the mesh,
	// not the app.
	SkipContainers []string

	// Detector thresholds (package comment).
	MinBaselineLines  int
	ElevatedMinErrors int
	ElevatedLift      float64
	ElevatedFactor    float64
	MinElevated       int
	MinSpan           time.Duration
	MinWindowErrors   int
	ChronicShare      float64
	ClearAfter        time.Duration
}

// DefaultConfig returns the shipped defaults.
func DefaultConfig() Config { return Config{}.normalize() }

func (c Config) normalize() Config {
	setD := func(v *time.Duration, d time.Duration) {
		if *v <= 0 {
			*v = d
		}
	}
	setI := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	setF := func(v *float64, d float64) {
		if *v <= 0 {
			*v = d
		}
	}
	setD(&c.Interval, 60*time.Second)
	setD(&c.Window, 8*time.Minute)
	setD(&c.Baseline, 30*time.Minute)
	setD(&c.MinBaseline, 3*time.Minute)
	setF(&c.QPS, 20)
	if c.Workers <= 0 {
		c.Workers = min(64, max(4, int(c.QPS+0.999)))
	}
	setD(&c.RequestTimeout, 10*time.Second)
	if c.TailLines <= 0 {
		c.TailLines = 1000
	}
	if c.LimitBytes <= 0 {
		c.LimitBytes = 256 << 10
	}
	setD(&c.FocusWindow, 15*time.Minute)
	setD(&c.RestartQuiet, 10*time.Minute)
	setD(&c.StateTTL, time.Hour)
	if c.ExcludeNamespaces == nil {
		c.ExcludeNamespaces = []string{"kube-system", "kube-public", "kube-node-lease"}
	}
	if c.ExcludeNamespacePrefixes == nil {
		c.ExcludeNamespacePrefixes = []string{"gke-", "gmp-"}
	}
	if c.SkipContainers == nil {
		c.SkipContainers = []string{"istio-proxy", "linkerd-proxy"}
	}
	setI(&c.MinBaselineLines, 50)
	setI(&c.ElevatedMinErrors, 3)
	setF(&c.ElevatedLift, 0.10)
	setF(&c.ElevatedFactor, 3)
	setI(&c.MinElevated, 3)
	setD(&c.MinSpan, 4*time.Minute)
	setI(&c.MinWindowErrors, 15)
	setF(&c.ChronicShare, 0.25)
	setD(&c.ClearAfter, 10*time.Minute)
	return c
}

// budget is the most reads one cycle may plan.
func (c Config) budget() int { return max(1, int(c.QPS*c.Interval.Seconds())) }

// Stats is a point-in-time view for the watch metrics. Counters are
// cumulative; gauges describe the last completed cycle.
type Stats struct {
	ReadsOK, ReadsFailed int64
	Lines, ErrorLines    int64
	Bytes                int64
	Cycles, Overruns     int64
	CycleSeconds         float64
	// RotationSeconds is how long the least-recently read eligible
	// workload has gone unread: the detection latency a fault with no
	// recent pod change waits for.
	RotationSeconds float64
	// Workloads tracked, armed and currently surging.
	Tracked, Armed, Surging int
}

// Source is the app-logs signal source.
type Source struct {
	cfg     Config
	client  kubernetes.Interface
	getter  logs.PodLogGetter
	factory informers.SharedInformerFactory
	pods    corev1listers.PodLister
	rs      appsv1listers.ReplicaSetLister
	limiter flowcontrol.RateLimiter

	mu        sync.Mutex
	emit      func(engine.Signal)
	workloads map[string]*workload // workloadRef.key() → state
	cursors   map[streamKey]cursor
	cycled    bool // a cycle completed: Clearance may call a missing workload deleted
	// rsSyncWait bounds the wait for the optional ReplicaSet cache: a
	// denied list retries forever and would otherwise block every cycle.
	rsSyncWait time.Duration
	stats      Stats

	// onCycle, when set, receives the stats after every cycle (the
	// watch metrics). Called without s.mu held.
	onCycle func(Stats)

	// now overrides time.Now for testing. nil = real clock.
	now func() time.Time
}

// WithCycleHook registers fn to receive the stats after every cycle.
func (s *Source) WithCycleHook(fn func(Stats)) { s.onCycle = fn }

// New constructs the source. client serves the pod and ReplicaSet
// informers (when no shared factory is attached) and, by default, the
// log reads; WithLogGetter replaces the latter.
func New(client kubernetes.Interface, cfg Config) *Source {
	cfg = cfg.normalize()
	s := &Source{
		cfg:        cfg,
		client:     client,
		workloads:  map[string]*workload{},
		cursors:    map[streamKey]cursor{},
		rsSyncWait: 30 * time.Second,
		limiter:    flowcontrol.NewTokenBucketRateLimiter(float32(cfg.QPS), max(1, int(cfg.QPS))),
	}
	if client != nil {
		s.getter = logs.ClientGetter(client)
	}
	return s
}

// WithLogGetter routes log reads through getter: the wiring passes a
// clientset with its own client-side limit so the log budget never
// starves the informers.
func (s *Source) WithLogGetter(g logs.PodLogGetter) {
	if g != nil {
		s.getter = g
	}
}

// WithFactory puts the source on the shared informer factory (§6.3).
func (s *Source) WithFactory(f informers.SharedInformerFactory) {
	if f == nil {
		return
	}
	s.factory = f
	s.pods = f.Core().V1().Pods().Lister()
	s.rs = f.Apps().V1().ReplicaSets().Lister()
}

// Name implements sources.Source.
func (s *Source) Name() string { return Name }

// Scope implements sources.Source: pods and their logs are namespaced.
func (s *Source) Scope() sources.Scope { return sources.ScopeNamespace }

// RequiredAccess implements sources.AccessDeclarer (§11). The
// ReplicaSet reads are optional: without them a Deployment's pods fold
// into their ReplicaSet instead.
func (s *Source) RequiredAccess() []sources.Requirement {
	return []sources.Requirement{
		{Resource: "pods", Verb: "list"},
		{Resource: "pods", Verb: "watch"},
		{Resource: "pods", Subresource: "log", Verb: "get"},
		{Group: "apps", Resource: "replicasets", Verb: "list", Optional: true},
		{Group: "apps", Resource: "replicasets", Verb: "watch", Optional: true},
	}
}

// ClearanceObserver returns the §7.4 clearance predicate. Register it
// before any pod- or readiness-scoped judge: the workload stays Ready
// throughout a surge, and a readiness judge would clear it wrongly.
func (s *Source) ClearanceObserver() engine.ClearanceObserver { return s }

// Stats returns a snapshot for the metrics.
func (s *Source) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

func (s *Source) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// Run implements sources.Source.
func (s *Source) Run(ctx context.Context, emit func(sources.Signal)) error {
	if s.getter == nil {
		return fmt.Errorf("%s: no log client", Name)
	}
	s.mu.Lock()
	s.emit = emit
	s.mu.Unlock()

	factory := s.factory
	if factory == nil {
		factory = informers.NewSharedInformerFactory(s.client, 0)
		s.WithFactory(factory)
		defer factory.Shutdown()
	}
	podInf := factory.Core().V1().Pods().Informer()
	rsInf := factory.Apps().V1().ReplicaSets().Informer()
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), podInf.HasSynced) {
		return fmt.Errorf("%s: pod informer cache sync failed", Name)
	}
	rsCtx, rsCancel := context.WithTimeout(ctx, s.rsSyncWait)
	rsSynced := cache.WaitForCacheSync(rsCtx.Done(), rsInf.HasSynced)
	rsCancel()
	if ctx.Err() != nil {
		return nil
	}
	if !rsSynced {
		log.Printf("%s: ReplicaSet cache did not sync within %s (is replicasets list/watch granted?); Deployment pods fold into their ReplicaSet", Name, s.rsSyncWait)
		s.rs = nil
	}
	log.Printf("%s: reading pod logs every %s on a budget of %.0f requests/s (up to %d reads per cycle); window %s over a %s baseline",
		Name, s.cfg.Interval, s.cfg.QPS, s.cfg.budget(), s.cfg.Window, s.cfg.Baseline)

	cycle := func() {
		s.send(s.pollOnce(ctx))
		if s.onCycle != nil {
			s.onCycle(s.Stats())
		}
	}
	cycle()
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			cycle()
		}
	}
}

func (s *Source) send(sigs []engine.Signal) {
	s.mu.Lock()
	emit := s.emit
	s.mu.Unlock()
	if emit == nil {
		return
	}
	for _, sig := range sigs {
		emit(sig)
	}
}

// pollOnce runs one cycle: plan reads under the budget, read, then
// evaluate every tracked workload.
func (s *Source) pollOnce(ctx context.Context) []engine.Signal {
	start := s.clock()
	groups, live, err := s.groups(start)
	if err != nil {
		log.Printf("%s: listing pods from the cache: %v", Name, err)
		return nil
	}
	plan := s.plan(groups, start)

	type done struct {
		rd    read
		lines []logs.LineInfo
		next  cursor
		bytes int
		err   error
	}
	jobs := make(chan read)
	results := make(chan done)
	var wg sync.WaitGroup
	for range s.cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for rd := range jobs {
				if err := s.limiter.Wait(ctx); err != nil {
					results <- done{rd: rd, err: err}
					continue
				}
				lines, next, n, err := s.fetch(ctx, rd, s.clock())
				results <- done{rd, lines, next, n, err}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for i, rd := range plan {
			// Stop dispatching once the cycle has used its interval:
			// the rest keep their place at the front of the next plan.
			if s.clock().Sub(start) >= s.cfg.Interval {
				log.Printf("%s: cycle reached its %s interval with %d of %d planned reads left; they go first next cycle", Name, s.cfg.Interval, len(plan)-i, len(plan))
				return
			}
			s.mu.Lock()
			rd.w.lastTried = start
			s.mu.Unlock()
			select {
			case jobs <- rd:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() { wg.Wait(); close(results) }()

	retainFor := s.cfg.Baseline + s.cfg.Window
	for d := range results {
		now := s.clock()
		s.mu.Lock()
		if d.err != nil {
			s.stats.ReadsFailed++
		} else {
			s.stats.ReadsOK++
		}
		s.stats.Bytes += int64(d.bytes)
		retain := now.Add(-retainFor)
		for _, li := range d.lines {
			if li.Probe {
				continue
			}
			s.stats.Lines++
			tpl := ""
			if li.Error {
				s.stats.ErrorLines++
				// Mask the whole line before the template cuts it: a
				// secret straddling the cut no longer matches.
				tpl = logs.MaskTemplate(emit.MaskString(li.Text), maxTemplateBytes)
			}
			d.rd.w.observe(li.Time, li.Error, tpl, retain)
		}
		if len(d.lines) > 0 || d.err == nil {
			s.cursors[streamKey{d.rd.pod.UID, d.rd.container}] = d.next
			d.rd.w.lastRead = now
		}
		s.mu.Unlock()
	}
	return s.finish(live, start)
}

// plan orders the cycle's reads and cuts them to the budget: focused
// workloads first, up to half the budget, then the least recently
// tried. The cap keeps constant churn (an HPA, spot preemption, a node
// upgrade) from starving everything else. Each workload gets one pod
// (rotating across its replicas) and all of that pod's readable
// containers; a pod whose containers do not fit is left for the next
// cycle. lastTried is set when a read is dispatched, so a planned read
// the cycle had no time for keeps its place.
func (s *Source) plan(groups []*group, now time.Time) []read {
	s.mu.Lock()
	defer s.mu.Unlock()
	type entry struct {
		g     *group
		w     *workload
		taken bool
	}
	entries := make([]*entry, 0, len(groups))
	for _, g := range groups {
		w := s.workloads[g.ref.key()]
		if w == nil || w.ref.uid != g.ref.uid {
			w = newWorkload(g.ref) // new, or recreated under the same name
			w.firstSeen = now
			s.workloads[g.ref.key()] = w
		}
		w.lastEligible = now
		entries = append(entries, &entry{g: g, w: w})
	}
	sort.SliceStable(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if !a.w.lastTried.Equal(b.w.lastTried) {
			return a.w.lastTried.Before(b.w.lastTried)
		}
		return a.g.ref.key() < b.g.ref.key()
	})
	budget := s.cfg.budget()
	var out []read
	take := func(e *entry, limit int) {
		pod := e.g.pods[e.w.nextPod%len(e.g.pods)]
		cs := s.containers(pod)
		if len(out)+len(cs) > limit {
			if len(out) != 0 {
				return
			}
			cs = cs[:limit] // one huge pod still gets read
		}
		e.taken = true
		e.w.nextPod++
		for _, c := range cs {
			out = append(out, read{w: e.w, pod: pod, container: c})
		}
	}
	focusCap := max(1, budget/2)
	for _, e := range entries {
		if e.g.focused && len(out) < focusCap {
			take(e, focusCap)
		}
	}
	for _, e := range entries {
		if len(out) >= budget {
			break
		}
		if !e.taken {
			take(e, budget)
		}
	}
	return out
}

// finish evaluates every tracked workload, prunes stale state and
// records the cycle's gauges.
func (s *Source) finish(live *inCache, start time.Time) []engine.Signal {
	now := s.clock()
	s.mu.Lock()
	defer s.mu.Unlock()

	// Cursors live as long as their pod is in the cache, eligible or
	// not: a pod ineligible for a while (a sidecar restarted) must not
	// backfill, and double-count, what it already delivered.
	for k := range s.cursors {
		if !live.pods[k.pod] {
			delete(s.cursors, k)
		}
	}

	var out []engine.Signal
	retain := now.Add(-(s.cfg.Baseline + s.cfg.Window))
	windowStart := now.Add(-s.cfg.Window)
	tracked, armed, surging := 0, 0, 0
	oldest := now
	for k, w := range s.workloads {
		if now.Sub(w.lastEligible) > s.cfg.StateTTL {
			delete(s.workloads, k)
			continue
		}
		w.present = live.workloads[k]
		w.prune(retain, windowStart)
		v := s.evaluate(w, now)
		if sig := s.judge(w, v, now); sig != nil {
			out = append(out, *sig)
		}
		tracked++
		if v.armed {
			armed++
		}
		if w.fired {
			surging++
		}
		if w.lastEligible.Equal(start) {
			since := w.lastTried
			if since.Before(w.firstSeen) {
				since = w.firstSeen // never planned yet: waiting since it appeared
			}
			if since.Before(oldest) {
				oldest = since
			}
		}
	}
	s.cycled = true
	s.stats.Cycles++
	s.stats.CycleSeconds = now.Sub(start).Seconds()
	if now.Sub(start) > s.cfg.Interval {
		s.stats.Overruns++
		log.Printf("%s: cycle took %s, longer than the %s interval; reads are falling behind (raise --app-logs-qps or --app-logs-interval)", Name, now.Sub(start).Truncate(time.Second), s.cfg.Interval)
	}
	s.stats.RotationSeconds = now.Sub(oldest).Seconds()
	s.stats.Tracked, s.stats.Armed, s.stats.Surging = tracked, armed, surging
	return out
}

// Clearance implements engine.ClearanceObserver for this source's
// incidents: cleared once the workload has gone ClearAfter without an
// elevated minute, or when it is gone.
func (s *Source) Clearance(inc engine.Incident) (engine.Clearance, bool) {
	if engine.CanonicalReason(inc.Key.Reason) != ReasonErrorRateJump {
		return engine.Clearance{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.cycled {
		return engine.Clearance{}, false
	}
	for _, w := range s.workloads {
		if w.ref.uid != inc.Key.UID {
			continue
		}
		if !w.present {
			// Deleted or scaled to zero: no pod left to read.
			return engine.Clearance{Cleared: true, Resolution: engine.ResolutionObjectDeleted}, true
		}
		if w.fired {
			return engine.Clearance{}, true
		}
		return engine.Clearance{Cleared: true, StableSince: w.recoveredSince, Resolution: engine.ResolutionRecovered}, true
	}
	return engine.Clearance{Cleared: true, Resolution: engine.ResolutionObjectDeleted}, true
}
