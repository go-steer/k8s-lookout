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

package watch

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/go-steer/k8s-lookout/pkg/sources/applogs"
)

// reasonLabelCap bounds the distinct values the free-form "reason"
// label may take on /metrics (#109); reasonOther is the collapse value
// for every new reason seen past the cap. Cardinality is then
// <= reasonLabelCap+1.
const reasonLabelCap = 100
const reasonOther = "other"

// namespaceLabelCap bounds the distinct values the "namespace" label
// may take on /metrics (#643), so dynamic/ephemeral namespaces (PR
// environments, batch tenants) cannot cause high series churn.
const namespaceLabelCap = 200
const namespaceOther = "other"

// fleetMetrics are the process-level sentinel metrics: the ones about
// clusters rather than from inside one.
//
// Separate from the metrics bundle because that bundle is per runner
// and carries a const cluster="<name>" label — which a cluster that
// never got a runner cannot have. cluster is an ordinary label here for
// exactly that reason (issue #388).
type fleetMetrics struct {
	clusterResolveErrors *prometheus.CounterVec
}

// Causes for lookout_cluster_resolve_errors_total. Both mean the same
// thing to an alert — a cluster in the fleet is not being watched — and
// differ only in what the operator has to fix.
const (
	// resolveSkipCredentials: the fleet named the cluster but its
	// credentials could not be minted (deleted cluster still in a
	// discovery listing, stale kubeconfig context, missing IAM).
	resolveSkipCredentials = "credentials"
	// resolveSkipDuplicateName: two clusters in the fleet share one
	// name, which is the sentinel's only handle on a cluster (#410).
	resolveSkipDuplicateName = "duplicate_name"
)

// newFleetMetrics registers the process-level metrics against the
// shared scrape registry. Unwrapped: see fleetMetrics on why cluster is
// a variable label here.
func newFleetMetrics(reg prometheus.Registerer) *fleetMetrics {
	fm := &fleetMetrics{
		clusterResolveErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_cluster_resolve_errors_total",
			Help: "Total clusters this process was told to watch and did not, by cluster and cause (issues #388, #410). credentials: the cluster could not be resolved into a client. duplicate_name: two clusters in the fleet share this name, which is the only handle the sentinel has on a cluster, so neither is watched. The cluster is SKIPPED, not fatal, so the rest of the fleet still runs — which means a non-zero value is a coverage gap: nothing is watching that cluster and its silence means nothing. Counted at startup, so it moves on process restart and on nothing else.",
		}, []string{"cluster", "cause"}),
	}
	reg.MustRegister(fm.clusterResolveErrors)
	return fm
}

// metrics bundles the sidecar's Prometheus counters + gauges. Kept
// as a struct so the wiring is testable — tests can construct a
// registry, wire metrics into it, and assert values without
// stringifying Prometheus output.
type metrics struct {
	registry                *prometheus.Registry
	eventsSeen              *prometheus.CounterVec
	eventsInjected          *prometheus.CounterVec
	eventsDedupSuppress     *prometheus.CounterVec
	eventsFiltered          *prometheus.CounterVec
	gateOutcomes            *prometheus.CounterVec
	scaleUpVerdictsRejected prometheus.Counter
	alertExcluded           prometheus.Counter
	alertExcludeRules       prometheus.Gauge
	alertExcludeRefused     prometheus.Gauge
	injectErrors            *prometheus.CounterVec
	injectShrinks           *prometheus.CounterVec
	sessionCreates          *prometheus.CounterVec
	activeIncidents         prometheus.Gauge
	recoveriesObserved      *prometheus.CounterVec
	recoveriesReverted      prometheus.Counter
	recoveryTracking        prometheus.Gauge
	recoveryDrops           *prometheus.CounterVec
	stormsFormed            prometheus.Counter
	stormsResolved          prometheus.Counter
	stormsActive            prometheus.Gauge
	stormMembers            *prometheus.CounterVec
	stormUpdates            prometheus.Counter
	watchboardEntries       *prometheus.CounterVec
	watchboardDigests       prometheus.Counter
	watchboardRotations     prometheus.Counter
	watchboardSessionsLost  prometheus.Counter
	watchboardBuffered      prometheus.Gauge
	watchboardReattached    *prometheus.CounterVec
	infoDropped             *prometheus.CounterVec
	findings                *prometheus.CounterVec
	storeRecords            *prometheus.CounterVec
	storeDrops              *prometheus.CounterVec
	storePruned             *prometheus.CounterVec
	enrichments             *prometheus.CounterVec
	enrichmentBytes         prometheus.Histogram
	enrichmentTruncated     prometheus.Counter
	enrichmentFailures      *prometheus.CounterVec
	memoryFacts             *prometheus.CounterVec
	distillErrors           prometheus.Counter
	triageOverrides         *prometheus.CounterVec
	triageFlips             prometheus.Counter
	triageRegressed         prometheus.Counter
	crossSourceFollowups    *prometheus.CounterVec
	repeatFollowups         *prometheus.CounterVec
	axReminders             *prometheus.CounterVec
	sinkInfo                *prometheus.GaugeVec
	runnerUp                prometheus.Gauge
	runnerRestarts          prometheus.Counter
	runnerTerminal          *prometheus.GaugeVec
	sourceDenied            *prometheus.GaugeVec
	namespaceErrors         *prometheus.CounterVec
	appLogsReads            *prometheus.CounterVec
	appLogsLines            *prometheus.CounterVec
	appLogsBytes            prometheus.Counter
	appLogsOverruns         prometheus.Counter
	appLogsCycleSeconds     prometheus.Gauge
	appLogsRotationSeconds  prometheus.Gauge
	appLogsWorkloads        *prometheus.GaugeVec

	// reasonSeen tracks the distinct free-form reason values already
	// admitted to the "reason" label, bounded by reasonLabelCap
	// (#109). Guarded by reasonMu — dispatch runs from source
	// callbacks concurrently.
	reasonMu   sync.Mutex
	reasonSeen map[string]struct{}

	// namespaceSeen tracks distinct namespace label values admitted to
	// event counters, bounded by namespaceLabelCap (#643).
	namespaceMu   sync.Mutex
	namespaceSeen map[string]struct{}
}

// newMetrics registers all sidecar metrics against a fresh registry
// and returns the bundle. Tests use this with an isolated registry and
// no cluster label — the production per-runner constructor is
// newMetricsFor.
func newMetrics() *metrics {
	reg := prometheus.NewRegistry()
	m := buildMetrics(reg)
	m.registry = reg
	return m
}

// newMetricsFor builds a metrics bundle whose every series carries a
// cluster="<name>" label, registered into the shared reg. One bundle
// per runner: the same metric names register N times without collision
// because the const-label VALUE differs per cluster (the Desc differs).
// The cluster label is ALWAYS present — including the single-cluster
// default — so several sentinels scraped into one Prometheus stay
// filterable by cluster (docs/multi-cluster-design.md).
func newMetricsFor(reg *prometheus.Registry, cluster string) *metrics {
	m := buildMetrics(prometheus.WrapRegistererWith(prometheus.Labels{"cluster": cluster}, reg))
	m.registry = reg
	return m
}

// buildMetrics constructs and registers the bundle against reg — a bare
// *prometheus.Registry (tests, no cluster label) or a
// cluster-label-wrapping Registerer (a runner). Callers set m.registry
// to the underlying *Registry that promhttp gathers from.
func buildMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		reasonSeen:    make(map[string]struct{}),
		namespaceSeen: make(map[string]struct{}),
		eventsSeen: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_events_seen_total",
			Help: "Total k8s events observed by the informer, before filter.",
		}, []string{"reason", "namespace"}),
		eventsInjected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_events_injected_total",
			Help: "Total events that survived filter + dedup and were POSTed to the daemon.",
		}, []string{"reason", "namespace"}),
		eventsDedupSuppress: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_events_deduped_total",
			Help: "Total events suppressed by the rolling-window dedup cache.",
		}, []string{"reason", "namespace"}),
		eventsFiltered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_events_filtered_total",
			Help: "Total signals rejected by the engine filter before dedup, by the rule that rejected them (reason_not_allowed|namespace_excluded|namespace_not_allowed|unhealthy_warmup|unhealthy_shutdown|unhealthy_debounce|crashloop_debounce|imagepull_transient_debounce|failedscheduling_not_pending|failedscheduling_stale|scaleup_hold|autopilot_scale_to_zero|failedscheduling_min_count|failedscheduling_min_span|settle). The leading-edge debounces, settle gate, and FailedScheduling verdict gate deliberately swallow events; without this counter a gate tuned too tight is indistinguishable from a broken watcher.",
		}, []string{"gate"}),
		gateOutcomes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_watch_gate_outcomes_total",
			Help: "Total settled-or-cleared outcomes for time-holding filter gates, by gate (settle) and outcome (forwarded when a held failure lasted past --settle and reached dedup, or self_resolved when it went unsighted for --settle plus 5m). Silent when --settle=0 (the default).",
		}, []string{"gate", "outcome"}),
		scaleUpVerdictsRejected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_watch_scaleup_verdicts_rejected_total",
			Help: "Total TriggeredScaleUp, NotTriggerScaleUp, or FailedScaleUp Pod events ignored by the capacity verdict memo because their reporter (source.component or reportingController) was not cluster-autoscaler or because involvedObject.namespace did not match metadata.namespace.",
		}),
		alertExcluded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_watch_alert_excluded_total",
			Help: "Total non-filtered signals matched by an --alert-excludes rule and downgraded to severity=info (stored when --store is set, counted and logged via info-drop otherwise) without opening a session.",
		}),
		alertExcludeRules: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lookout_watch_alert_exclude_rules",
			Help: "Number of active alert-exclude rules currently loaded from --alert-excludes.",
		}),
		alertExcludeRefused: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lookout_watch_alert_exclude_refused",
			Help: "1 when the most recent --alert-excludes hot-reload failed (previous valid rules stay in force); 0 when the last load or reload succeeded.",
		}),
		injectErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_inject_errors_total",
			Help: "Total payload deliveries (or incident opens) against the configured sink that returned a non-2xx response or transport error. Counts sink operations regardless of --sink.",
		}, []string{"reason", "http_code"}),
		injectShrinks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_inject_shrinks_total",
			Help: "Total payloads shrunk to fit --inject-max-bytes before delivery (issue #198), by what was shed (enrichment|message|member_fingerprints|watchboard_entries). Identity is never dropped; a counted incident still routed. A rising enrichment count means --enrich-cap is set too high for the sink's inject ceiling; member_fingerprints means a storm outgrew the ceiling and its member list was cut to the earliest arrivals (#336); watchboard_entries means --watchboard-batch is too large for it and the oldest warnings in the digest were dropped (#337).",
		}, []string{"shed"}),
		sessionCreates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_session_creates_total",
			Help: "Total incident-open attempts against the configured sink (core-agent: POST /sessions; webhook: POST /incidents), labeled by outcome.",
		}, []string{"outcome"}),
		activeIncidents: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lookout_active_incidents",
			Help: "Current number of incidents in the sidecar's dedup cache.",
		}),
		recoveriesObserved: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_recoveries_observed_total",
			Help: "Total kind=resolved outcome records emitted (§7.4), by resolution (recovered|object_deleted).",
		}, []string{"resolution"}),
		recoveriesReverted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_recoveries_reverted_total",
			Help: "Total kind=resolved.reverted records emitted: symptom recurred within the revert window after a resolve.",
		}),
		recoveryTracking: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lookout_recovery_tracking",
			Help: "Current number of bound incidents the recovery tracker is watching for clearance.",
		}),
		recoveryDrops: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_recovery_drops_total",
			Help: "Total resolved signals dropped instead of injected, by cause (unknown_session: binding lost, e.g. restart without --dedup-persist).",
		}, []string{"cause"}),
		stormsFormed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_storms_formed_total",
			Help: "Total kind=storm incidents opened by blast-radius correlation (§7.5).",
		}),
		stormsResolved: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_storms_resolved_total",
			Help: "Total storms resolved because every member incident cleared (§7.4 + §7.5).",
		}),
		stormsActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lookout_storms_active",
			Help: "Currently open (unresolved) storms.",
		}),
		stormMembers: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_storm_members_total",
			Help: "Total incidents folded into storms, by how they joined (suppressed: per-incident session never opened; superseded: pre-storm session pointed at the storm; attached: late arrival).",
		}, []string{"kind"}),
		stormUpdates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_storm_updates_total",
			Help: "Total kind=storm.update size refreshes injected into storm sessions (membership grew past a reporting threshold: doubling or +10, max one per minute).",
		}),
		watchboardEntries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_watchboard_entries_total",
			Help: "Total warning-class signals buffered onto the shared watchboard digest (§7.7), by signal kind.",
		}, []string{"kind"}),
		watchboardDigests: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_watchboard_digests_total",
			Help: "Total kind=watchboard.digest injects flushed to the watchboard session.",
		}),
		watchboardRotations: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_watchboard_rotations_total",
			Help: "Total size-based watchboard session rotations (§15 Q2): a fresh session opened after --watchboard-rotate digest injects.",
		}),
		watchboardSessionsLost: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_watchboard_sessions_lost_total",
			Help: "Total watchboard digest flushes where the target session disappeared on the sink (HTTP 404/410, issue #689), causing the sentinel to forget the dead session ID, advance generation, open a new session, and retry the warning batch.",
		}),
		watchboardBuffered: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lookout_watchboard_buffered",
			Help: "Warning-class signals currently buffered awaiting the next watchboard digest flush.",
		}),
		watchboardReattached: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_watchboard_reattached_total",
			Help: "Total buffered warnings delivered as a kind=family.member followup into an existing per-incident session sharing their blast-radius ancestor, instead of a digest entry (§7.7, issue #220), by signal kind.",
		}, []string{"kind"}),
		infoDropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_info_dropped_total",
			Help: "Total info-severity signals routed to the §7.7 stored-only class (no inject anywhere), by signal kind. With --store set they are persisted (§9.1); without it they are dropped after counting.",
		}, []string{"kind"}),
		// The one collector that is about what the sentinel FOUND
		// rather than how the sentinel is running (#288). Everything
		// else here measures the machine — informer lag, queue depth,
		// dispatch latency, store size — so "critical findings are
		// rising in this cluster" was not answerable from /metrics at
		// all.
		//
		// Counted once per DISTINCT finding, at the point dedup says
		// the window is fresh and before any routing branch: an
		// info-class signal that is only stored, a warning batched
		// into the watchboard, and a critical that opens a session
		// all count the same. This is deliberately not a measure of
		// inject volume — lookout_events_injected_total already is —
		// because a downgraded finding is still a finding.
		//
		// Namespace is deliberately NOT a label: kind is bounded by
		// the declared ledger, severity is 3, and cluster comes free
		// from the per-runner wrapper, but namespace is unbounded and
		// is where this series would blow up. Use the store or the
		// read path for per-namespace questions.
		findings: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_findings_total",
			Help: "Total distinct findings the sentinel detected, by signal kind and severity — counted once per fresh dedup window, before severity routing, so stored-only and watchboard-batched findings count alongside injected ones. Always carries the cluster label. Namespace is deliberately absent (cardinality); rate() over this is the cluster's health trend.",
		}, []string{"kind", "severity"}),
		storeRecords: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_store_records_total",
			Help: "Total occurrences committed to the §9.1 store, by routing outcome (injected|suppressed|storm|storm-member|watchboard|info-stored|resolved).",
		}, []string{"route"}),
		storeDrops: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_store_write_drops_total",
			Help: "Total occurrence records LOST by the §9.1 store's write path, by cause (buffer_full: the non-blocking writer buffer overflowed; write_error: a batch insert failed). The store is telemetry, not a system of record — drops are loud, never blocking.",
		}, []string{"cause"}),
		storePruned: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_store_pruned_rows_total",
			Help: "Total occurrence rows deleted by the §9.1 prune loop, by cause (ttl: older than --store-ttl; size: oldest-first eviction after --store-max-mb was exceeded).",
		}, []string{"cause"}),
		enrichments: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_enrichments_total",
			Help: "Total §7.6 enrichment runs, by outcome (ok: every stage succeeded; partial: some stage failed, the rest attached; failed: no section computed — the inject still fires, carrying enrichment_error trailers; skipped: nothing to build, the incident object is not a workload and names none, so the inject fires with no bundle at all rather than one describing the resolver).",
		}, []string{"outcome"}),
		enrichmentBytes: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "lookout_enrichment_bytes",
			Help: "Size of the attached enrichment bundle in bytes, after the --enrich-cap prefix cut (the §15 Q3 telemetry that will inform the fixed-vs-model-aware cap revisit).",
			// 512B .. 64KiB: brackets the 16KiB default cap from both sides.
			Buckets: prometheus.ExponentialBuckets(512, 2, 8),
		}),
		enrichmentTruncated: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_enrichment_truncated_total",
			Help: "Total enrichment bundles the --enrich-cap byte budget truncated at a section boundary (dropped sections become overflow trailers naming the follow-up command).",
		}),
		enrichmentFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_enrichment_failures_total",
			Help: "Total enrichment stage failures, by stage (resolve|spec|delta|edges|radius|logs). Failures never block the inject; they surface as enrichment_error trailers in the attached bundle.",
		}, []string{"stage"}),
		memoryFacts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_memory_facts_total",
			Help: "Total §9.2 distilled facts written (upserts included) by the scheduled distiller pass, by fact class.",
		}, []string{"class"}),
		distillErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_distill_errors_total",
			Help: "Total failed §9.2 distiller passes. A failed pass loses freshness only — the next pass re-derives every fact from the occurrence window.",
		}),
		triageOverrides: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_triage_overrides_total",
			Help: "Total §9.4 severity-routing decisions refined by an open triage-status record, by action (downgraded: agent's severity_override lowered the class; upgraded: it raised it; escalated: status=escalated pinned critical).",
		}, []string{"action"}),
		triageFlips: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_triage_resolved_flips_total",
			Help: "Total §9.4 triage-status records flipped to resolved by §7.4 recovery injects (the automatic lifecycle — resolved records join the §9.3 corpus).",
		}),
		triageRegressed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_triage_regressed_total",
			Help: "Total kind=triage.regressed evidence followups: a downgraded incident's dedup-window count reached --triage-regress-factor times its count at downgrade time. Evidence only, never a re-page.",
		}),
		crossSourceFollowups: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_cross_source_followups_total",
			Help: "Total dedup-window duplicates injected as followups because their source family differs from the incident's opening source (leading/reactive joins made session-visible), by joining source family.",
		}, []string{"source"}),
		repeatFollowups: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_repeat_followups_total",
			Help: "Total followups injected for an incident that was still open when its dedup window lapsed (issue #599), by type: reminder is a pure reminder (repeat_count above 0, on the doubling schedule up to 1h), change is a material change (new message shape or severity, or a rate jump), open is the full open payload re-sent because the initial delivery had failed. Occurrences absorbed between reminders count in lookout_events_deduped_total.",
		}, []string{"type"}),
		axReminders: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_ax_reminders_total",
			Help: "Pure reminders (repeat_count above 0) handled by the ax sink (issue #599), by outcome: held (the task was idle, so the reminder was kept instead of waking it), superseded (a held reminder replaced by a newer one for the same session), delivered (a held reminder sent ahead of the next real inject to its task), direct (sent at once because the task was busy), dropped (a held reminder that expired after 3h, was evicted past 4096 held, or failed delivery). Zero with other sinks.",
		}, []string{"outcome"}),
		sinkInfo: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lookout_sink_info",
			Help: "The configured agent sink (--sink), value fixed at 1 on the active label (core-agent|webhook). ADDITIVE metric: the sink is process-level config, so it rides this info gauge instead of a new label on the operation counters — existing scrapes keep their exact series identities.",
		}, []string{"sink"}),
		runnerUp: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "lookout_runner_up",
			Help: "1 while this cluster's watch loop is running, 0 otherwise. Always carries the cluster label; in a multi-cluster process (issue #208) one series per watched cluster reports that runner's liveness independently.",
		}),
		runnerRestarts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lookout_runner_restarts_total",
			Help: "Total in-process restarts of this cluster's runner by the supervisor after it exited while the process stayed up (multi-cluster fate isolation, issue #208). Stays zero in the single-cluster default, where a runner exit ends the process and the kubelet owns restart.",
		}),
		runnerTerminal: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lookout_runner_terminal",
			Help: "1 when the supervisor has GIVEN UP on this cluster: the runner exited for a reason no retry can fix (access_denied — the authorizer refused a required permission), so it is no longer being watched and no longer being restarted (issue #383). ADDITIVE metric rather than a label on lookout_runner_up, which keeps its exact series identity. The alert to write: a series at 1 means a cluster in the fleet is dark until someone changes a grant. Stays absent in the single-cluster default, where such an exit ends the process instead.",
		}, []string{"reason"}),
		sourceDenied: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "lookout_source_denied",
			Help: "1 when a permission this source held at STARTUP is denied now, confirmed over consecutive SelfSubjectAccessReview sweeps (--access-recheck, issue #385); back to 0 when the grant returns. required=true means the source cannot run at all and this cluster's runner is stopping for it; required=false is one degraded dimension on a source that keeps going. The alert to write: any series at 1 means the sentinel has lost coverage it used to have — the silence from that source no longer means the cluster is healthy.",
		}, []string{"source", "resource", "required"}),
		namespaceErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lookout_namespace_errors_total",
			Help: "Total times a --watch-scope=namespace namespace was skipped at runner start, by namespace and cause (access_denied: the Event list/watch grant there was refused, so the namespace is not watched while the others are; issue #407). A skipped namespace is a coverage gap, and this counter is what keeps its silence from reading as health — the alert to write is any increase. Absent unless --watch-scope=namespace.",
		}, []string{"namespace", "cause"}),
	}
	reg.MustRegister(
		m.eventsSeen,
		m.eventsInjected,
		m.eventsDedupSuppress,
		m.eventsFiltered,
		m.gateOutcomes,
		m.scaleUpVerdictsRejected,
		m.alertExcluded,
		m.alertExcludeRules,
		m.alertExcludeRefused,
		m.injectErrors,
		m.injectShrinks,
		m.sessionCreates,
		m.activeIncidents,
		m.recoveriesObserved,
		m.recoveriesReverted,
		m.recoveryTracking,
		m.recoveryDrops,
		m.stormsFormed,
		m.stormsResolved,
		m.stormsActive,
		m.stormMembers,
		m.stormUpdates,
		m.watchboardEntries,
		m.watchboardDigests,
		m.watchboardRotations,
		m.watchboardSessionsLost,
		m.watchboardBuffered,
		m.watchboardReattached,
		m.infoDropped,
		m.findings,
		m.storeRecords,
		m.storeDrops,
		m.storePruned,
		m.enrichments,
		m.enrichmentBytes,
		m.enrichmentTruncated,
		m.enrichmentFailures,
		m.memoryFacts,
		m.distillErrors,
		m.triageOverrides,
		m.triageFlips,
		m.triageRegressed,
		m.crossSourceFollowups,
		m.repeatFollowups,
		m.axReminders,
		m.sinkInfo,
		m.runnerUp,
		m.runnerRestarts,
		m.runnerTerminal,
		m.sourceDenied,
		m.namespaceErrors,
	)
	reg.MustRegister(m.initAppLogs()...)
	return m
}

// boundReason caps the cardinality of the free-form reason label
// (#109): the first reasonLabelCap distinct reasons keep their real
// value; any further NEW reason collapses to reasonOther. Event.reason
// is free-form (raw k8s events + scheduler-predicate text), so an
// unbounded reason label would grow /metrics without limit.
func (m *metrics) boundReason(reason string) string {
	m.reasonMu.Lock()
	defer m.reasonMu.Unlock()
	if m.reasonSeen == nil {
		m.reasonSeen = make(map[string]struct{})
	}
	if _, ok := m.reasonSeen[reason]; ok {
		return reason
	}
	if len(m.reasonSeen) >= reasonLabelCap {
		return reasonOther
	}
	m.reasonSeen[reason] = struct{}{}
	return reason
}

// boundNamespace caps the cardinality of the namespace label on
// event counters (#643): the first namespaceLabelCap distinct
// namespaces keep their real name; further new namespaces collapse
// to namespaceOther.
func (m *metrics) boundNamespace(ns string) string {
	m.namespaceMu.Lock()
	defer m.namespaceMu.Unlock()
	if m.namespaceSeen == nil {
		m.namespaceSeen = make(map[string]struct{})
	}
	if _, ok := m.namespaceSeen[ns]; ok {
		return ns
	}
	if len(m.namespaceSeen) >= namespaceLabelCap {
		return namespaceOther
	}
	m.namespaceSeen[ns] = struct{}{}
	return ns
}

// serveMetrics starts a small HTTP server exposing /metrics, /healthz
// and /readyz on addr. Blocks until ctx is cancelled; returns any
// listener error. Callers start it in a goroutine and use ctx
// cancellation for shutdown.
//
// When addr == "" the server is skipped entirely (metrics still get
// collected in-process; just not exposed). Useful for tests + tiny
// deployments that don't have a Prometheus scraper.
//
// rd may be nil, in which case /readyz answers exactly like /healthz —
// for callers that have no runners to be ready about.
func serveMetrics(ctx context.Context, addr string, reg *prometheus.Registry, rd *readiness) error {
	if addr == "" {
		<-ctx.Done()
		return nil
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	// Simple liveness probe — no /metrics dependency, so K8s can
	// use it as a livenessProbe without conflating "prometheus is
	// scraping" with "the process is up."
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	// Readiness is a different question from liveness and deserves a
	// different answer (issue #285): "has this process established its
	// watches", not "is it running". A sentinel whose informers are
	// still listing is up but blind.
	//
	// ?verbose adds the per-cluster breakdown, on 200 as well as on
	// 503 (issue #383). The 503 body already names what is missing;
	// the case verbose exists for is the 200 — a fleet process is
	// ready while watching 24 of its 26 clusters, and the two it has
	// given up on are invisible in a bare "ok". Same query parameter
	// and same [+]/[-] line shape as kube-apiserver's /readyz?verbose,
	// because an operator reaching for it already knows that one.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, req *http.Request) {
		if rd == nil {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok\n"))
			return
		}
		ok, why := rd.ready()
		code := http.StatusOK
		if !ok {
			code = http.StatusServiceUnavailable
		}
		if req.URL.Query().Has("verbose") {
			// The verdict is passed in, not recomputed, so the trailer
			// line can never disagree with the status code.
			body := rd.report(ok, why)
			w.WriteHeader(code)
			_, _ = w.Write([]byte(body))
			return
		}
		w.WriteHeader(code)
		if !ok {
			_, _ = fmt.Fprintf(w, "not ready: %s\n", why)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	// Bind synchronously so port-in-use fails fast; then serve
	// in a goroutine and let ctx cancellation drive shutdown.
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("metrics: listen %s: %w", addr, err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- server.Serve(ln) }()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

// initAppLogs builds the app-logs source's metrics (issue #950) and
// returns them for registration; kept out of buildMetrics for length.
func (m *metrics) initAppLogs() []prometheus.Collector {
	m.appLogsReads = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_applogs_reads_total",
		Help: "Total pod log reads by the app-logs source (issue #950), by result (ok|failed). Zero unless --sources names app-logs.",
	}, []string{"result"})
	m.appLogsLines = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_applogs_lines_total",
		Help: "Total log lines the app-logs source classified, by class (all|error); probe-noise lines are not counted. Zero unless --sources names app-logs.",
	}, []string{"class"})
	m.appLogsBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "lookout_applogs_bytes_total",
		Help: "Total bytes of pod logs the app-logs source read. Zero unless --sources names app-logs.",
	})
	m.appLogsOverruns = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "lookout_applogs_cycle_overruns_total",
		Help: "Total app-logs cycles that took longer than --app-logs-interval: reads are falling behind the budget. Zero unless --sources names app-logs.",
	})
	m.appLogsCycleSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "lookout_applogs_cycle_seconds",
		Help: "Duration of the last app-logs cycle (plan, read, evaluate). Zero unless --sources names app-logs.",
	})
	m.appLogsRotationSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "lookout_applogs_rotation_seconds",
		Help: "How long the least recently read eligible workload had gone unread at the end of the last app-logs cycle: the detection latency for a fault with no recent pod change. About --app-logs-interval on a small cluster; it grows with the workload count at a fixed --app-logs-qps. Zero unless --sources names app-logs.",
	})
	m.appLogsWorkloads = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "lookout_applogs_workloads",
		Help: "Workloads the app-logs source tracks, by state (tracked|armed|surging): armed means a healthy baseline exists to jump from; surging means applogs.error_surge is latched. Zero unless --sources names app-logs.",
	}, []string{"state"})
	return []prometheus.Collector{
		m.appLogsReads, m.appLogsLines, m.appLogsBytes, m.appLogsOverruns,
		m.appLogsCycleSeconds, m.appLogsRotationSeconds, m.appLogsWorkloads,
	}
}

// observeAppLogs copies one app-logs cycle's stats into the metrics:
// counters advance by the delta since prev, gauges take cur.
func (m *metrics) observeAppLogs(prev, cur applogs.Stats) {
	if m == nil {
		return
	}
	m.appLogsReads.WithLabelValues("ok").Add(float64(cur.ReadsOK - prev.ReadsOK))
	m.appLogsReads.WithLabelValues("failed").Add(float64(cur.ReadsFailed - prev.ReadsFailed))
	m.appLogsLines.WithLabelValues("all").Add(float64(cur.Lines - prev.Lines))
	m.appLogsLines.WithLabelValues("error").Add(float64(cur.ErrorLines - prev.ErrorLines))
	m.appLogsBytes.Add(float64(cur.Bytes - prev.Bytes))
	m.appLogsOverruns.Add(float64(cur.Overruns - prev.Overruns))
	m.appLogsCycleSeconds.Set(cur.CycleSeconds)
	m.appLogsRotationSeconds.Set(cur.RotationSeconds)
	m.appLogsWorkloads.WithLabelValues("tracked").Set(float64(cur.Tracked))
	m.appLogsWorkloads.WithLabelValues("armed").Set(float64(cur.Armed))
	m.appLogsWorkloads.WithLabelValues("surging").Set(float64(cur.Surging))
}
