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
	"errors"
	"flag"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/go-steer/k8s-lookout/internal/axsink"
	clusterfleet "github.com/go-steer/k8s-lookout/internal/fleet"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/engine"
	"github.com/go-steer/k8s-lookout/pkg/inject"
	"github.com/go-steer/k8s-lookout/pkg/kube"
	"github.com/go-steer/k8s-lookout/pkg/sources"
	"github.com/go-steer/k8s-lookout/pkg/sources/applogs"
	"github.com/go-steer/k8s-lookout/pkg/sources/autoscaling"
	"github.com/go-steer/k8s-lookout/pkg/sources/capacity"
	"github.com/go-steer/k8s-lookout/pkg/sources/degradation"
	"github.com/go-steer/k8s-lookout/pkg/sources/expiry"
	"github.com/go-steer/k8s-lookout/pkg/sources/gateway"
	"github.com/go-steer/k8s-lookout/pkg/sources/ingress"
	"github.com/go-steer/k8s-lookout/pkg/sources/k8sevents"
	"github.com/go-steer/k8s-lookout/pkg/sources/notifications"
	"github.com/go-steer/k8s-lookout/pkg/sources/objectstate"
	"github.com/go-steer/k8s-lookout/pkg/sources/quota"
	"github.com/go-steer/k8s-lookout/pkg/sources/rollout"
	"github.com/go-steer/k8s-lookout/pkg/sources/saturation"
	"github.com/go-steer/k8s-lookout/pkg/sources/tokenburn"
	"github.com/go-steer/k8s-lookout/pkg/sources/workload"
)

// The frozen `lookout watch` flag surface (M0 contract; §14 CLI
// stability): the flag-shaped config, parseFlags/newFlagSet, and
// validate — misconfig fails before any network / API touching.

// flags is the CLI-shaped config, parsed once in main and threaded
// to the components. All fields match --flag-name in the design
// doc's "Sidecar CLI" section.
type flags struct {
	daemonURL                string
	tokenEnv                 string
	mode                     string
	targetSession            string
	owner                    string
	sink                     string
	sinkURL                  string
	sinkTokenEnv             string
	axServer                 string
	axTaskTemplate           string
	axWatchboardTaskTemplate string
	axRouterURL              string
	axTaskScope              string
	axServerTLS              bool
	axCAFile                 string
	axTokenEnv               string
	axRouterBundle           string
	axRouterTrust            string
	axRouterName             string
	reasons                  string
	namespaces               string
	excludeNamespaces        string
	watchScope               string
	// admittedNamespaces is the run-scoped subset of the --watch-scope
	// namespaces whose grants passed admitNamespaces; nil until a run sets
	// it. See scopeNamespaces.
	admittedNamespaces       []string
	sources                  string
	accessRecheck            time.Duration
	rolloutObserve           time.Duration
	saturationInterval       time.Duration
	saturationWindow         time.Duration
	saturationWarn           time.Duration
	degradationWindow        time.Duration
	degradationDrop          float64
	expiryInterval           time.Duration
	expiryWarn               time.Duration
	expiryNamespaces         string
	expiryACMEGrace          time.Duration
	capacityPoll             time.Duration
	pendingAge               time.Duration
	gatewayGrace             time.Duration
	quotaPoll                time.Duration
	quotaWindow              time.Duration
	quotaWarn                float64
	notificationsSub         string
	tokenPoll                time.Duration
	appLogsInterval          time.Duration
	appLogsWindow            time.Duration
	appLogsMinBaseline       time.Duration
	appLogsQPS               float64
	burnMultiple             float64
	burnETA                  time.Duration
	tokenBudgetUSD           float64
	tokenEndpoint            string
	dedupWindow              time.Duration
	dedupPersist             string
	unhealthyMinCount        int
	unhealthyStartupGrace    time.Duration
	backoffMinCount          int
	imagePullTransientMin    int
	failedSchedulingMinCount int
	failedSchedulingMinSpan  time.Duration
	scaleUpHold              time.Duration
	autopilotScaleToZeroHold bool
	settle                   time.Duration
	recoveryStableFor        time.Duration
	storm                    string
	stormWindow              time.Duration
	stormMin                 int
	stormMine                bool
	stormMineMin             int
	stormClusterFallback     bool
	severity                 severityFlag
	alertExcludes            string
	watchboardBatch          int
	watchboardFlush          time.Duration
	watchboardRotate         int
	enrich                   string
	enrichCap                int
	injectMaxBytes           int
	enrichLogLines           int
	enrichTimeout            time.Duration
	enrichLists              string
	enrichListsPreflight     bool
	store                    string
	storeTTL                 time.Duration
	storeMaxMB               int
	triageRegressFactor      int
	distillInterval          time.Duration
	graphSnapshotInterval    time.Duration
	// severityOverrides is the parsed --severity map, populated by
	// validate().
	severityOverrides map[string]engine.Severity
	// alertExcludeRules and alertExcludeRaw hold the validated initial
	// --alert-excludes file parsed by validate().
	alertExcludeRules []AlertExcludeRule
	alertExcludeRaw   []byte
	// sourcesAutoResolved records that --sources=auto expanded this
	// list: the auto summary already reported per-source degradation
	// lines, so realMain's Probe pass skips re-reporting them (#145
	// review finding 3 — one fact, one line).
	sourcesAutoResolved bool
	inCluster           bool
	kubeconfig          string
	kubeQPS             float64
	kubeBurst           int
	clusterName         string
	clusters            string
	clustersFrom        string
	project             string
	region              string
	zone                string
	logLevel            string
	dryRun              bool
	metricsAddr         string
	snapshotInterval    time.Duration
	otelExporter        string
}

// parseFlags reads argv into flags. Returns nil on --help (main
// exits 0). Any other parse error surfaces as an error so main can
// report + exit 2 (POSIX convention for CLI misuse).
func parseFlags(args []string) (*flags, error) {
	fs, f := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return f, nil
}

// newFlagSet declares the full `lookout watch` flag surface onto a
// fresh FlagSet. Split from parseFlags so FlagInventory (flagdocs.go)
// can walk the SAME declarations the sentinel parses — the docs-site
// flag table is derived from this set, never maintained by hand.
func newFlagSet() (*flag.FlagSet, *flags) {
	fs := flag.NewFlagSet("lookout watch", flag.ContinueOnError)
	f := &flags{}

	// Required.
	fs.StringVar(&f.daemonURL, "daemon-url", "", "Base URL of the core-agent daemon (http://... or https://...). Required.")
	fs.StringVar(&f.tokenEnv, "token-env", "", "Env var name holding the bearer token for the daemon. Required.")

	// Session routing.
	fs.StringVar(&f.mode, "mode", "per-incident", "Session routing mode: per-incident (create per (uid,reason)) or shared (all to --target-session).")
	fs.StringVar(&f.targetSession, "target-session", "", "Required when --mode=shared: SessionID to post all injects to.")
	fs.StringVar(&f.owner, "owner", "", "X-Asserted-Caller value for POST /sessions in per-incident mode. Sidecar must be in daemon's proxy_identities.")

	// Agent sink (docs/agent-sink-design.md). The default is the
	// core-agent daemon client the sentinel has always spoken, so
	// deployments that omit --sink keep behaving identically.
	fs.StringVar(&f.sink, "sink", sinkCoreAgent, "Agent sink receiving incident payloads: core-agent (default: POST /sessions + /sessions/<sid>/inject against --daemon-url) or webhook (generic receiver: POST <sink-url>/incidents opens an incident with the schema-v1 payload JSON as the body; POST <sink-url>/incidents/<id>/events appends follow-ups), or ax (incidents run in Agent Executor tasks, one per incident or one per cluster, reached through Agent Substrate's router with the core-agent session calls; see --ax-server and --ax-task-scope).")
	fs.StringVar(&f.sinkURL, "sink-url", "", "Base URL of the generic webhook receiver (no trailing slash). Required with --sink=webhook. https is STRONGLY recommended: plain http is allowed (remote receivers are the point) but warns loudly at startup — incident payloads and the bearer token ride unencrypted.")
	fs.StringVar(&f.sinkTokenEnv, "sink-token-env", "", "Env var name holding the bearer token the webhook sink sends as Authorization: Bearer. Optional (unset = unauthenticated POSTs); only valid with --sink=webhook.")
	fs.StringVar(&f.axServer, "ax-server", "", "Agent Executor (AX) API address (host:port; plaintext gRPC unless --ax-server-tls), e.g. ax-server.ax-system.svc:8080. Required with --sink=ax: incidents run in AX tasks (docs/ax-sink-design.md).")
	fs.BoolVar(&f.axServerTLS, "ax-server-tls", false, "Dial --ax-server over TLS, verifying its certificate against the system roots (or --ax-ca-file) and the host name in --ax-server. Off by default: AX itself serves plaintext gRPC, so TLS needs a front that terminates it (a load balancer, gateway or mesh), which is the shape for an AX in another cluster. Only valid with --sink=ax.")
	fs.StringVar(&f.axCAFile, "ax-ca-file", "", "PEM file of CA certificates added to the system roots when verifying the --ax-server TLS certificate (for a front with a private CA). Requires --ax-server-tls. Applies to the AX API only: the router is verified against --ax-router-trust-bundle.")
	fs.StringVar(&f.axTokenEnv, "ax-token-env", "", "Env var name holding a bearer token (e.g. a Google ID token or service JWT) sent as per-RPC authorization metadata on every AX gRPC call. Optional (unset = unauthenticated gRPC); requires --ax-server-tls and --sink=ax.")
	fs.StringVar(&f.axTaskTemplate, "ax-task-template", "", "Path to the AX Task manifest every incident and storm task runs as (image, command, egress, http.port), and the watchboard task when --ax-watchboard-task-template is unset; the ax sink sets metadata.name per task (see --ax-task-scope). Required with --sink=ax.")
	fs.StringVar(&f.axWatchboardTaskTemplate, "ax-watchboard-task-template", "", "Path to the AX Task manifest the cluster's watchboard task (lookout-wb-<cluster>-<hash8>) runs as; defaults to --ax-task-template when unset so existing deployments behave identically. Lets the long-lived watchboard digest session use a distinct prompt, step budget, or resource limits from per-incident tasks. Only valid with --sink=ax and --ax-task-scope=incident.")
	fs.StringVar(&f.axRouterURL, "ax-router-url", defaultAXRouterURL, "Agent Substrate router the ax sink reaches its tasks through (no trailing slash). An https URL is mutual TLS: lookout presents the pod certificate in --ax-router-credential-bundle and verifies the router against --ax-router-trust-bundle and --ax-router-server-name, which is the only ingress Substrate v0.6 and later serve; the pod's SPIFFE ID, spiffe://cluster.local/ns/<namespace>/sa/<serviceaccount>, must be in Substrate's ingressAllowedSPIFFEIDs. An http URL is plain HTTP, for a Substrate v0.5 or earlier router (the default before lookout v0.43). Only valid with --sink=ax.")
	fs.StringVar(&f.axRouterBundle, "ax-router-credential-bundle", axsink.DefaultRouterCredentialBundle, "Client credential for an https --ax-router-url: the credentialBundlePath file of a podCertificate projected volume from signer podidentity.podcert.ate.dev/identity (a PKCS#8 private key followed by the certificate chain, leaf first). Re-read as the kubelet rotates it. The default is where Agent Substrate's own components mount it. Set it empty for one-way TLS against the system roots instead (a TLS-terminating front that does its own client authentication). Only valid with --sink=ax and an https --ax-router-url.")
	fs.StringVar(&f.axRouterTrust, "ax-router-trust-bundle", axsink.DefaultRouterTrustBundle, "PEM bundle the router's certificate must chain to, for an https --ax-router-url with a credential bundle: a clusterTrustBundle projection of signer servicedns.podcert.ate.dev/identity, label podcert.ate.dev/canarying=live. Re-read as it rotates. Only valid with --sink=ax and --ax-router-credential-bundle.")
	fs.StringVar(&f.axRouterName, "ax-router-server-name", axsink.DefaultRouterServerName, "Name the router's certificate is verified against (and sent as SNI), for an https --ax-router-url with a credential bundle. The default is the only name on Substrate's router certificate, which omits the .cluster.local suffix the default URL uses. Empty verifies the URL's host instead. Every Service in the cluster can get a certificate from the same CA for its own name, so this check is what identifies the router. Only valid with --sink=ax and --ax-router-credential-bundle.")
	fs.StringVar(&f.axTaskScope, "ax-task-scope", axScopeIncident, "How the ax sink maps incidents onto AX tasks: incident (default: each incident and each storm runs in its own task, named from lookout's incident identity, plus one watchboard task per cluster) or cluster (one long-lived task per cluster, named from the cluster name; every incident gets its own session in it, which uses far fewer Substrate workers). Either way, an incident that comes back reopens into its earlier session; with --store that survives a restart. Only valid with --sink=ax.")

	// Event filtering.
	fs.StringVar(&f.reasons, "reason", "", "Comma-separated allow-list of Event.Reason values. Empty = shipped default set.")
	fs.StringVar(&f.namespaces, "namespace", "", "Comma-separated allow-list of namespaces. Empty = all namespaces. A post-watch output filter, NOT a watch scope or a security boundary: every namespace is still listed, watched and cached. Use --exclude-namespace to shrink what is watched, or --watch-scope=namespace to make the namespaces named here the watch scope (and a security boundary).")
	fs.StringVar(&f.excludeNamespaces, "exclude-namespace", "", "Comma-separated deny-list of namespaces. Scopes the watch: the informers list and watch with a metadata.namespace!= field selector, so these namespaces never enter the cache. Cluster-scoped objects (nodes) are unaffected. Under --watch-scope=namespace there is nothing left to exclude: only the listed namespaces are watched, and naming one of them here is a usage error.")
	fs.StringVar(&f.watchScope, "watch-scope", watchScopeCluster, "What the informers list and watch: cluster (the default — every namespace) or namespace (only the namespaces listed in --namespace, comma-separated; --namespace is then a real watch scope and a security boundary, and each listed namespace needs only a namespaced Role). In namespace scope cluster-scoped objects are still read cluster-wide where a source needs them (nodes, persistent volumes, webhook configurations): with a node-read ClusterRole beside the Roles, node-dependent sources and storm correlation keep working; under Roles alone --sources=auto skips them, a named one fails startup, and --storm=auto resolves off — one log line each. A listed namespace whose Event grant is refused is skipped loudly (lookout_namespace_errors_total), not fatal, unless every one is. Applies to every cluster in multi-cluster mode.")

	// Signal sources (§7.2: sources are individually enabled).
	// DEFAULT CHANGED to auto (2026-07-27, zero-deployed-users policy;
	// the pre-auto default was k8s-events only): auto probes each
	// portable source's declared needs at startup and enables what the
	// deployment supports — see resolveSourcesAuto in auto.go. An
	// explicit list keeps the original §11 semantics exactly: every
	// named source's probe failure is fatal, and --sources=k8s-events
	// reproduces the old default byte-for-byte.
	fs.StringVar(&f.sources, "sources", autoValue, "Comma-separated signal sources to enable, or auto (the default): probe the portable sources' needs at startup — RBAC via SelfSubjectAccessReview, plus metrics.k8s.io presence for saturation — and enable what this deployment supports, skipping misses with one loud line each (k8s-events must pass; a sentinel that cannot watch events is misdeployed). Known sources: k8s-events, object-state, rollout, workload, autoscaling, saturation, degradation, expiry, capacity, ingress, gateway, quota, notifications, token-burn, app-logs. quota (project tier), notifications (needs --notifications-subscription), token-burn (core-agent cost stack) and app-logs (continuous pod log reads, experimental) are never auto-enabled. An explicit list keeps §11 semantics: a named source's missing REQUIRED grant is fatal (optional dimensions — saturation's nodes/proxy PVC read — still degrade loudly instead, issue #145).")

	// §11 capability re-check (issue #385). The startup probe is a
	// point-in-time answer; this is the same question asked again for
	// as long as the process runs.
	fs.DurationVar(&f.accessRecheck, "access-recheck", sources.DefaultAccessRecheck, "How often to re-run the §11 SelfSubjectAccessReview probe over every enabled source's declared access, so a grant revoked AFTER startup surfaces as a kind=sentinel.access_revoked signal instead of a silently empty watch. A denial must repeat across two consecutive sweeps before it counts, so IAM propagation does not read as a revocation. Losing a REQUIRED permission stops this cluster's runner (the same terminal path a startup refusal takes); an optional one degrades loudly and keeps running. 0 disables the re-check.")

	// Rollout source thresholds (§7.2 row 3). ADDITIVE flag; only
	// meaningful with --sources=...,rollout.
	fs.DurationVar(&f.rolloutObserve, "rollout-observe", 3*time.Minute, "How long a new revision must make zero ready-count progress (while the old revision stays healthy) before rollout.stall fires. Fired well before progressDeadlineSeconds.")

	// Saturation source knobs (§7.2 row 4). ADDITIVE flags; only
	// meaningful with --sources=...,saturation.
	fs.DurationVar(&f.saturationInterval, "saturation-interval", 30*time.Second, "Sampling interval for the saturation source (metrics.k8s.io + kubelet volume stats).")
	fs.DurationVar(&f.saturationWindow, "saturation-window", 90*time.Minute, "Regression window for saturation forecasts; a forecast needs samples spanning at least half of it (the §8 linear-<window>-window confidence basis).")
	fs.DurationVar(&f.saturationWarn, "saturation-warn", 60*time.Minute, "Forecast ETA below which saturation.forecast fires at severity warning (critical fires below 15m); clearance requires the ETA to recede beyond 2x this threshold.")

	// Degradation source thresholds (§7.2 row 5). ADDITIVE flags; only
	// meaningful with --sources=…,degradation.
	fs.DurationVar(&f.degradationWindow, "degradation-window", 15*time.Minute, "Trend window for the degradation source's ready-ratio series and probe-flap counting. Must be > 0.")
	fs.Float64Var(&f.degradationDrop, "degradation-drop", 0.3, "Minimum capacity loss (with >= 2 distinct downward steps) that fires degradation.capacity: the smaller of the ready-ratio drop from window start and the share of the window's peak ready endpoints gone. A step counts only when the ready count and the ratio both fall, so a scale-up, rollout surge or scale-down never fires. Must be in (0, 1].")

	// Expiry source thresholds (§7.2 row 6). ADDITIVE flags; only
	// meaningful with --sources=…,expiry. The critical threshold (72h)
	// is design-fixed, not a flag.
	fs.DurationVar(&f.expiryInterval, "expiry-interval", time.Hour, "Interval between expiry scans (periodic paged LISTs — deliberately no Secret informer). Must be > 0.")
	fs.DurationVar(&f.expiryWarn, "expiry-warn", 336*time.Hour, "Warning threshold for expiry.warning: certificates with notAfter inside this window fire at warning severity (critical at the design-fixed 72h). Must be >= 72h.")
	fs.StringVar(&f.expiryNamespaces, "expiry-namespaces", "", "Comma-separated namespaces the expiry scan LISTs secrets/serviceaccounts/Certificates in. Empty = all namespaces (the --watch-scope namespaces under --watch-scope=namespace). Scopes the sensitive secrets-list grant (§11) — the startup RBAC probe verifies exactly this scope.")
	fs.DurationVar(&f.expiryACMEGrace, "expiry-acme-grace", 15*time.Minute, "How long a cert-manager ACME Challenge may stay pending (or an Order stay pending with no Challenge), timed from its creationTimestamp, before expiry.challenge_stuck / expiry.order_failed fires; terminal failures (invalid/errored/expired) fire on observation. Discovery-gated on acme.cert-manager.io. Also the first-issuance grace for a cert-manager Certificate that has never issued: still Ready=False (DoesNotExist/Issuing) with no recorded failure, it is not reported until this long after its creationTimestamp. Must be > 0.")

	// Capacity source knobs (§7.2 row 7, §10.1). ADDITIVE flags; only
	// meaningful with --sources=…,capacity. The critical pending-age
	// escalation (15m) is design-fixed, not a flag.
	fs.DurationVar(&f.capacityPoll, "capacity-poll", 60*time.Second, "Poll interval for the capacity source's cluster-autoscaler-status ConfigMap read, provider scale-decision query, and pending-pod age sweep. Must be > 0.")
	fs.DurationVar(&f.pendingAge, "pending-age", 5*time.Minute, "How long a pod must be Pending+Unschedulable before capacity.pending-aged fires at warning (critical at the design-fixed 15m, or at this value when set higher). Must be > 0.")

	// Gateway source knobs (§7.2 gateway row, #168). ADDITIVE flag; only
	// meaningful with --sources=…,gateway. The grace window absorbs
	// normal load-balancer provisioning latency (a fresh Gateway sits at
	// Programmed=False for minutes) before a sustained status-condition
	// failure fires.
	fs.DurationVar(&f.gatewayGrace, "gateway-grace", 5*time.Minute, "How long a Gateway/HTTPRoute status condition (Programmed/Accepted/ResolvedRefs=False, reason != Pending) must be sustained — timed from its lastTransitionTime — before gateway.programming_failed / gateway.route_rejected fires. Absorbs normal LB provisioning latency. Must be > 0.")

	// Quota source knobs (§7.2 row 8, §10.2). ADDITIVE flags; only
	// meaningful with --sources=…,quota — which is a PER-PROJECT
	// opt-in: exactly one sentinel per GCP project enables it (§11
	// Project tier), and it requires a quota-capable cloud provider
	// (loud startup error otherwise). The severity thresholds
	// (warning ETA<7d or usage>=90%; critical ETA<48h or >=98%) are
	// design-fixed, not flags.
	fs.DurationVar(&f.quotaPoll, "quota-poll", 15*time.Minute, "Poll interval for the quota source's inventory read and per-watched-quota history query. Must be > 0.")

	fs.DurationVar(&f.quotaWindow, "quota-window", 7*24*time.Hour, "History window the quota usage slope is fitted over (the §8 linear-<window> confidence basis); a forecast needs usage points spanning at least half of it. Must be > 0.")
	fs.Float64Var(&f.quotaWarn, "quota-warn", 0.80, "Usage/limit ratio above which a quota is always watched (history fetched every poll) in addition to the top-10 nearest exhaustion. Must be in (0, 1).")

	// Notifications source (post-M5 #130). ADDITIVE flag; only
	// meaningful with --sources=...,notifications.
	fs.StringVar(&f.notificationsSub, "notifications-subscription", "", "Subscription the notifications source reads (GKE: a Pub/Sub subscription on the cluster's notificationConfig topic) — either projects/<p>/subscriptions/<name> or a bare name resolved against the provider project. Required when the notifications source is enabled.")

	// Token-burn source knobs (§7.2 row 9, §12). ADDITIVE flags; only
	// meaningful with --sources=…,token-burn. The cost stack rides
	// the SAME daemon the injector talks to (core-agent v2.7.0's GET
	// /sessions + GET /sessions/{app}/{sid}/usage), so the source
	// reuses --daemon-url/--token-env; --token-endpoint overrides the
	// base URL for split deployments. The sustain count (2 polls) and
	// regression window (15m) are design-fixed, not flags.
	fs.DurationVar(&f.tokenPoll, "token-poll", 60*time.Second, "Poll interval for the token-burn source's cost-stack reads (core-agent GET /sessions + per-session /usage). Must be > 0.")
	fs.Float64Var(&f.burnMultiple, "burn-multiple", 4, "Session token rate at or above this multiple of the cross-session trailing-median baseline (sustained 2 polls) fires token.burn at warning. Must be > 1.")
	fs.DurationVar(&f.burnETA, "burn-eta", 30*time.Minute, "Budget-exhaustion projection inside this window fires token.burn at critical (with the §8 linear forecast); clearance requires the ETA to recede beyond 2x this threshold. Must be > 0.")
	fs.Float64Var(&f.tokenBudgetUSD, "token-budget-usd", 0, "Per-session spend budget in USD for the token-burn source's critical trigger; 0 (default) = unknown, budget trigger disarmed. Lookout-side config because core-agent v2.7.0 does not expose its CostCeiling over the attach API (TODO(core-agent) in pkg/sources/tokenburn). Must be >= 0.")
	// App-logs source knobs (issue #950). ADDITIVE, experimental; only
	// meaningful with --sources=…,app-logs. Detector thresholds stay
	// Config fields (the saturation CritETA precedent).
	fs.DurationVar(&f.appLogsInterval, "app-logs-interval", 60*time.Second, "Planning cycle of the app-logs source: every interval it reads up to --app-logs-qps x interval pod log streams, workloads with a pod created in the last 15m first, then the least recently read (experimental). Must be > 0.")
	fs.DurationVar(&f.appLogsWindow, "app-logs-window", 8*time.Minute, "Evaluation window of the app-logs source: a workload fires applogs.error_surge when at least 3 minutes in this window, spanning at least 4, have an error share well above its own 30-minute baseline (experimental). Must be >= 5m: the current minute is still filling.")
	fs.DurationVar(&f.appLogsMinBaseline, "app-logs-min-baseline", 3*time.Minute, "Minimum baseline minutes with log lines before an app-logs workload can fire: a workload erroring from its first line never arms (experimental). Must be > 0.")
	fs.Float64Var(&f.appLogsQPS, "app-logs-qps", 20, "Request budget of the app-logs source in pod log reads per second, at any cluster size; on a large cluster the rotation period grows instead (lookout_applogs_rotation_seconds) (experimental). Must be > 0.")
	fs.StringVar(&f.tokenEndpoint, "token-endpoint", "", "Override base URL for the core-agent cost stack (default: --daemon-url — the §3 boundary rides the same daemon the injector talks to). No trailing slash.")

	// Dedup.
	fs.DurationVar(&f.dedupWindow, "dedup-window", 5*time.Minute, "Rolling window for (uid,reason) dedup. An incident still open when its window lapses gets a reminder followup (repeat_count) instead of a new open; reminders back off from this window, doubling, to 1h.")
	fs.StringVar(&f.dedupPersist, "dedup-persist", "", "Optional path to persist dedup cache across sidecar restart. In multi-cluster mode this is a stem: each runner gets its own file, suffixed with the cluster's project/location/name, so snapshots never clobber each other.")
	fs.IntVar(&f.unhealthyMinCount, "unhealthy-min-count", 3, "Require this many consecutive Unhealthy events before firing.")
	fs.DurationVar(&f.unhealthyStartupGrace, "unhealthy-startup-grace", 2*time.Minute, "Drop Unhealthy events that are a readiness or startup probe failing while its container is still coming up: the container has not been Ready since it last started and the failures fall within this long of that start, or they all came before its first Ready, or they belong to a run that crashed within this long of its start (the restart is the crash-loop gates' signal) (experimental). The kubelet probes a port nothing listens on yet several times in a container's first seconds, so the count debounce alone opens a session for every slow-starting pod of every rollout. A container still not Ready past the grace fires as before. Readiness failures from a pod being deleted, or already gone from the synced pod cache, are dropped too (gate=unhealthy_shutdown): a rollout's last probe of the pod it replaced. Liveness failures are never dropped. Needs the pod cache (owner resolution: pods list/watch); counted on lookout_events_filtered_total{gate=unhealthy_warmup}. 0 disables both. Must be >= 0.")
	fs.IntVar(&f.backoffMinCount, "backoff-min-count", 3, "Require the crash-loop family (canonical CrashLoopBackOff — kubelet's repeating BackOff cycle) to reach this Event.Count before firing, so a transient startup blip that self-heals does not open a noise session. Image-pull backoff is gated separately by --imagepull-transient-min-count. 1 fires on the first event.")
	fs.IntVar(&f.imagePullTransientMin, "imagepull-transient-min-count", 3, "Require an image-pull failure whose cause is RETRYABLE (registry 429/quota, 5xx, timeout, connection reset) to reach this Event.Count before firing, so a rate limit kubelet clears on its own does not open a noise session. Terminal causes (bad tag, denied, no space) and unrecognized ones still fire on the first event. 1 fires on the first event.")
	fs.IntVar(&f.failedSchedulingMinCount, "failedscheduling-min-count", engine.DefaultFailedSchedulingMinCount, "Require an unruled FailedScheduling event to reach this Event.Count before passing the verdict gate (experimental). Active only when the capacity source is enabled; 1 disables the count backstop. Disable all four FailedScheduling knobs (--failedscheduling-min-count=1 --failedscheduling-min-span=0 --scaleup-hold=0 --autopilot-scale-to-zero-hold=false) to restore event-#1 pass-through.")
	fs.DurationVar(&f.failedSchedulingMinSpan, "failedscheduling-min-span", engine.DefaultFailedSchedulingMinSpan, "Require an unruled FailedScheduling event past --failedscheduling-min-count to span at least this duration (LastSeen - FirstSeen) before firing (experimental). Active only when the capacity source is enabled; 0 disables the span backstop.")
	fs.DurationVar(&f.scaleUpHold, "scaleup-hold", engine.DefaultScaleUpHold, "How long a cluster-autoscaler TriggeredScaleUp verdict holds FailedScheduling events for that pod, measured from the verdict timestamp to the event's LastSeen (experimental). Active only when the capacity source is enabled; NotTriggerScaleUp and FailedScaleUp release the hold immediately, and capacity.pending-aged bounds any forged-event mute at 15m. 0 disables the hold.")
	fs.BoolVar(&f.autopilotScaleToZeroHold, "autopilot-scale-to-zero-hold", true, "Hold unruled FailedScheduling events whose exact message is 'no nodes available to schedule pods' when pkg/cloud.Provider reports a GKE Autopilot cluster (experimental). Active only when the capacity source is enabled; fails open (inactive) when no cloud provider is linked or ClusterConfig is unavailable.")
	fs.DurationVar(&f.settle, "settle", 0, "Minimum wall-clock span (LastSeen - FirstSeen) a settle-family k8s-event failure (canonical CrashLoopBackOff, or allowlisted transient Failed startup-race messages) must last after crossing its count threshold before forwarding (experimental). 0 (the default) leaves count-only timing unchanged; e.g. --settle=2m opts into the settle hold and reports forwarded vs self_resolved outcomes on lookout_watch_gate_outcomes_total{gate=settle}. FailedMount, Unhealthy, ImagePullBackOff, FailedScheduling, OOMKilled, Evicted, NodeNotReady, NetworkNotReady, and non-allowlisted Failed are exempt. Must be >= 0.")

	// Recovery injects (§7.4).
	fs.DurationVar(&f.recoveryStableFor, "recovery-stable-for", 5*time.Minute, "How long a cleared symptom must stay clear before kind=resolved is injected into the incident's session; recurrence within this window after a resolve fires kind=resolved.reverted. 0 disables recovery tracking.")

	// Storm correlation (§7.5). DEFAULT CHANGED to auto (2026-07-27,
	// zero-deployed-users policy; the flag was a default-false bool
	// before): auto probes the graph informer grants at startup and
	// resolves on/off with a loud line either way — see
	// resolveStormAuto in auto.go. --storm=on keeps the original
	// explicit-opt-in semantics: a missing grant is a fatal startup
	// error. SYNTAX CHANGED with the type: bare `--storm` (valid bool
	// syntax) now errors; write --storm=on.
	fs.StringVar(&f.storm, "storm", stormAuto, "Storm correlation (§7.5): auto (the default — probe the graph informers' grants at startup: pods/nodes/replicasets list+watch; all present resolves on, a miss resolves off with one loud line naming the grant), on (fatal at startup when a grant is missing), or off. true/false are aliases for on/off; bare --storm is no longer valid syntax. When on, new incidents sharing a blast-radius key (nearest common topology ancestor) group into one kind=storm session.")
	fs.DurationVar(&f.stormWindow, "storm-window", engine.DefaultStormWindow, "Second-level correlation window for storm formation. 0 disables correlation even with --storm=on.")
	fs.IntVar(&f.stormMin, "storm-min", engine.DefaultStormMin, "Minimum incidents sharing a blast-radius key within --storm-window to form a storm. Must be >= 2.")
	// Off by default, deliberately. A declared key means somebody
	// modelled that blast radius; a mined one means the sentinel noticed
	// a coincidence and decided it was a cause. That is the right trade
	// on a cluster whose faults nobody has modelled yet, and the wrong
	// one to make on an operator's behalf without being asked.
	fs.BoolVar(&f.stormMine, "storm-mine", false, "Also correlate on DISCOVERED keys (issue #225): when --storm-mine-min incidents in the window share an exact image reference, node or container, group them into one storm even though no topology ancestor or external dependency connects them. Off by default — a mined key is circumstantial, so it needs more members than a modelled one, and every mined storm names what it grouped on. Requires storm correlation on.")
	fs.IntVar(&f.stormMineMin, "storm-mine-min", 0, fmt.Sprintf("Minimum incidents sharing a mined attribute value to form a storm. 0 (the default) means auto: the larger of %d and --storm-min. An explicit value must be >= --storm-min — a discovered key must never be cheaper to form than a modelled one. Effective only with --storm-mine.", engine.DefaultMinedMin))
	fs.BoolVar(&f.stormClusterFallback, "storm-cluster-fallback", true, "Group simultaneous NODE failures that nothing else groups (issue #334) under a synthetic Cluster ancestor, so a fleet-wide outage is one page instead of one per node. Applies only to nodes carrying no topology.kubernetes.io/zone label (a zone key is the modelled answer and always wins) and is deliberately expensive to trigger: a fifth of the fleet, at least 3 nodes, all inside 20s, and the storm expires after 5 idle minutes. Set false to keep one session per node. Requires storm correlation on.")

	// Severity routing (§7.7). ADDITIVE flags: with no --severity
	// overrides the routes follow the source-stamped defaults, and the
	// M0 surface (k8s-events only, all critical) behaves identically.
	// The watchboard flags only matter in per-incident mode — in
	// --mode=shared ALL severities keep routing to --target-session
	// (frozen contract) and the watchboard machinery is disabled.
	fs.Var(&f.severity, "severity", "Per-kind severity override(s): kind=level[,kind=level...] with level one of critical|warning|info. Repeatable and additive; overrides the source-stamped §7.7 default for that kind. Each kind may appear at most once.")
	fs.StringVar(&f.alertExcludes, "alert-excludes", "", "Path to a YAML `file` of alert-exclude rules (experimental): top-level excludes: list where each rule specifies involved-object kind (case-insensitive) plus at least one narrowing matcher (namespace, reason, or name with optional trailing * prefix), and optional multi-cluster cluster/project/location. Matches across all signal kinds (so excluding Pod FailedScheduling also demotes capacity.pending-aged). Matching signals downgrade to severity=info (persisted when --store is set; counted and logged via info-drop when --store is unset) after --severity and triage-status overrides. Hot-reloaded every 1m and on SIGHUP without restarting; missing, unreadable, or malformed files at startup, or combining with --mode=shared, exit 2.")
	fs.IntVar(&f.watchboardBatch, "watchboard-batch", 5, "Buffered warning-class signals that trigger a watchboard digest flush (per-incident mode; §7.7). Must be >= 1.")
	fs.DurationVar(&f.watchboardFlush, "watchboard-flush", 60*time.Second, "Maximum age of a buffered warning before the watchboard digest flushes regardless of batch size. Must be > 0.")
	fs.IntVar(&f.watchboardRotate, "watchboard-rotate", 200, "Digest injects per watchboard session before size-based rotation (§15 Q2) opens a fresh session. Must be >= 1.")

	// Enrichment (§7.6). ADDITIVE flags with the design's normative
	// defaults: critical incidents get the in-process bundle attached
	// to their initial inject; the enrichment field is omitempty, so
	// deployments that set --enrich=off (or run --mode=shared) keep
	// byte-identical payloads.
	fs.StringVar(&f.enrich, "enrich", "critical", "Which severities get §7.6 enrichment on their per-incident session's initial inject: critical (default), warning (critical+warning), or off.")
	fs.IntVar(&f.enrichCap, "enrich-cap", 4096, "Byte budget for the attached enrichment bundle (§15: fixed budget). Kept under --inject-max-bytes so the bundle plus the rest of the payload clears the daemon's per-inject ceiling with headroom for the double-JSON envelope. Truncation happens at section boundaries; dropped sections become overflow trailers naming the lookout command that reproduces them.")
	fs.IntVar(&f.injectMaxBytes, "inject-max-bytes", inject.MaxInjectBytes, "Per-inject wire-body ceiling the dispatcher fits payloads to before POSTing (default matches the core-agent daemon's 8192-byte limit). An over-limit payload is shrunk least-signal-first — enrichment dropped, then message truncated — never identity, so the incident still routes; without this the daemon 400s the whole inject and a new incident lands as an empty session (issue #198).")
	fs.IntVar(&f.enrichLogLines, "enrich-log-lines", 200, "Log tail per container stream distilled into the enrichment bundle's logs section. Must be >= 1.")
	fs.DurationVar(&f.enrichTimeout, "enrich-timeout", 5*time.Second, "Hard wall-clock budget for one enrichment run; on expiry the inject fires with whatever sections completed plus enrichment_error trailers. Must be > 0.")
	fs.StringVar(&f.enrichLists, "enrich-lists", "all", "Which cluster resources the scoped-list enrichment fallback reads: 'all' (default), a comma-separated allowlist (pods,deployments), or subtractions (all,-secrets) to keep the watcher SA least-privilege. Denied or deselected lists degrade to a partial bundle with a skipped= note on the head, never a resolve failure.")
	fs.BoolVar(&f.enrichListsPreflight, "enrich-lists-preflight", false, "Before the scoped-list pass, SelfSubjectAccessReview each selected resource and drop the denied ones proactively (fewer 403s in the watcher log); falls back to reactive Forbidden-skip if SSAR is not permitted.")

	// Occurrence store (§9.1). ADDITIVE flags, default OFF: with no
	// --store the sentinel behaves exactly as before (info-severity
	// signals are counted and dropped). The path is ALWAYS explicit —
	// there is no default location (and never one under $HOME; the
	// store belongs on the same volume as --dedup-persist).
	fs.StringVar(&f.store, "store", "", "Path to the sentinel-local SQLite occurrence store (§9.1), e.g. /var/lib/lookout/lookout.db — put it on the --dedup-persist volume. Every emitted signal is recorded with its routing outcome; info-severity signals are persisted instead of dropped. In multi-cluster mode this is a stem: each runner opens its own file, suffixed with the cluster name, and --store-max-mb bounds EACH one. Reach a fleet file from the CLI with the same stem plus --store-cluster. Empty (default) disables the store.")
	fs.DurationVar(&f.storeTTL, "store-ttl", 720*time.Hour, "Retention for stored occurrences (§9.1 default 30 days); the prune loop deletes older rows. Must be > 0.")
	fs.IntVar(&f.storeMaxMB, "store-max-mb", 512, "Size bound for the occurrence store in MiB; when exceeded, the oldest occurrences are pruned first (loudly). Bounds EACH store, so a multi-cluster fleet may use this much per cluster — a deliberate choice over a fleet budget divided N ways, which would make one cluster's retention depend on how many clusters discovery found. Must be >= 1.")

	// §9.4 regression evidence (M4 observation 3). ADDITIVE flag;
	// only meaningful with --store (the triage-status records live
	// there). The threshold is a simple multiplier over the window
	// count at downgrade time — deliberately not a rate model.
	fs.IntVar(&f.triageRegressFactor, "triage-regress-factor", 3, "A downgraded incident (§9.4 severity_override) whose dedup-window count reaches this multiple of its count at downgrade time gets ONE kind=triage.regressed evidence followup into its bound session — never an automatic re-page (docs/triage-status-write-design.md). Must be >= 2; 0 disables.")

	// Distilled memories (§9.2). ADDITIVE flag: the distiller runs
	// only with --store — the occurrence window it reads AND the
	// in-tree memory backend it writes both live there (pkg/memory
	// documents why the sentinel store stands in for core-agent's
	// shared Memory interface until one exists to bind to).
	fs.DurationVar(&f.distillInterval, "distill-interval", 6*time.Hour, "How often the §9.2 distiller pass converts recurring occurrences into durable memory facts (requires --store; the pass reads the last 7d of occurrences). 0 disables distillation. Must be >= 0.")

	// Graph history (§6.6). ADDITIVE flag: history turns on only when
	// BOTH --store and the graph feed (--storm) are active — without a
	// resident graph there is nothing to snapshot, and without a store
	// there is nowhere to put it. Point-in-time queries (--at) and
	// `triage changes` read what this writes.
	fs.DurationVar(&f.graphSnapshotInterval, "graph-snapshot-interval", 5*time.Minute, "How often to persist a compressed topology snapshot to --store (§6.6; the per-delta change log is written continuously). Effective only with --store AND storm correlation on (the graph feed). Must be > 0.")

	// Kubernetes client.
	fs.BoolVar(&f.inCluster, "in-cluster", false, "Use in-cluster service account credentials. Auto-detected inside a pod.")
	fs.StringVar(&f.kubeconfig, "kubeconfig", "", "Explicit kubeconfig path. Used outside a pod.")
	fs.Float64Var(&f.kubeQPS, "kube-qps", float64(kube.DefaultQPS), "Client-side Kubernetes API request rate limit (queries per second). Must be > 0.")
	fs.IntVar(&f.kubeBurst, "kube-burst", kube.DefaultBurst, "Client-side Kubernetes API burst ceiling. Must be >= 1.")
	fs.StringVar(&f.clusterName, "cluster-name", "", "Human-readable cluster name included in every inject payload.")

	// Multi-cluster (issue #208): opt one process into watching several
	// clusters. Off by default — one sentinel per cluster stays the
	// recommended deployment. Both paths reach each cluster
	// kubeconfig-free via the cloud provider's own credentials (GKE: ADC
	// over the control-plane DNS endpoint), so they need a Fleet-capable
	// provider (-tags gke); on a default build they fail loudly.
	fs.StringVar(&f.clusters, "clusters", "", "Multi-cluster: comma-separated name=endpoint pairs to watch from one process, e.g. prod-us=abc.us-central1.gke.goog,prod-eu=def.europe-west1.gke.goog. A bare endpoint derives a short name from its first DNS label. Mutually exclusive with --clusters-from; needs a Fleet-capable provider (-tags gke). Leave empty for the one-sentinel-per-cluster default.")
	fs.StringVar(&f.clustersFrom, "clusters-from", "", "Multi-cluster: discover the clusters to watch instead of listing them. A comma-separated list of scopes, which may be mixed: a project or project/location (GKE: Container API ListClusters), fleet:<host-project> (a GKE fleet's member clusters, across projects), folders/<id> or organizations/<id> (every cluster beneath, found through Cloud Asset Inventory, or a Resource Manager walk of the folder tree when that API is off or unsearchable, which is logged). Cloud scopes need a Fleet-capable provider (-tags gke) and run as its identity; clusters found twice are watched once. Or the reserved value kubeconfig (optionally kubeconfig:<path>) to watch one cluster per context in a kubeconfig instead — no cloud API and no build tag, so EKS, on-prem and kind fleets work; with no path it follows client-go's search ($KUBECONFIG, colon-separated and merged, else ~/.kube/config), which is also how you select a subset. Mutually exclusive with --clusters.")

	// Deployment identity (§8). ADDITIVE flags: zone/project complete
	// the (fingerprint, cluster/project/zone) fleet-rollup join on
	// source-namespaced payloads, and zone participates in the
	// fingerprint hash. Precedence: explicit flag > cloud-provider
	// metadata (a provider implementing cloud.Identity, e.g. gke on
	// tagged builds) > empty. Empty zone keeps the pre-wiring
	// zone-less fingerprints byte-identical — deployments that set
	// nothing behave exactly as before.
	fs.StringVar(&f.project, "project", "", "Cloud project/account the cluster runs in, stamped into §8 payloads. Empty = detect from the cloud provider's metadata when a provider is compiled in; vanilla clusters can set it explicitly.")
	fs.StringVar(&f.region, "region", "", "Region the cluster runs in, stamped into §8 payloads. Set for zonal and regional clusters alike. Empty = detect from the cloud provider's metadata when a provider is compiled in; vanilla clusters can set it explicitly. Setting either --region or --zone stops metadata detection for BOTH — a half-flagged location would mix a flag's region with a metadata zone somewhere else.")
	fs.StringVar(&f.zone, "zone", "", "Zone the cluster runs in, stamped into §8 payloads. Set it only for a ZONAL cluster: a regional cluster has no zone of its own (its nodes are spread across the region's zones), and leaving it empty there is the correct answer, not a gap. The failure domain — this zone when set, else --region — is what enters the signal fingerprint hash, so a deployment that stamps neither produces domain-less fingerprints: stable, but cross-cluster joins within a failure domain need one stamped.")

	// Operational.
	fs.StringVar(&f.logLevel, "log-level", "info", "One of: debug, info, warn, error.")
	fs.BoolVar(&f.dryRun, "dry-run", false, "Watch the cluster for real (informers, sources, filter/dedup/routing all run) but print inject payloads to stdout instead of calling the daemon/sink. Needs cluster access like a normal run.")
	fs.StringVar(&f.metricsAddr, "metrics-addr", "", "Prometheus /metrics + /healthz + /readyz listener address (host:port). Empty = disabled.")
	fs.DurationVar(&f.snapshotInterval, "snapshot-interval", 30*time.Second, "How often to persist the dedup cache when --dedup-persist is set. 0 = only on shutdown.")

	// OpenTelemetry — mirrors the daemon's config.otel.exporter shape.
	// When "otlp", honors standard OTEL_EXPORTER_OTLP_ENDPOINT env vars.
	// The W3C traceparent propagator is registered globally regardless
	// of this setting so outbound POSTs carry trace context to a
	// tracing-enabled daemon even when the watcher itself isn't
	// exporting spans locally (rare but useful during phased rollouts).
	fs.StringVar(&f.otelExporter, "otel-exporter", "none", "OpenTelemetry span exporter: none | console | otlp. The OTEL_TRACES_EXPORTER env var overrides this.")

	return fs, f
}

// sink* are the --sink values (docs/agent-sink-design.md).
const (
	sinkCoreAgent = "core-agent"
	sinkWebhook   = "webhook"
	sinkAX        = "ax"

	axScopeIncident = "incident"
	axScopeCluster  = "cluster"
)

// defaultAXRouterURL is Agent Substrate's in-cluster router Service. Its
// https listener (443) is the only ingress from Substrate v0.6 on; the
// default was the plain-http port before lookout v0.43 (issue #809).
const defaultAXRouterURL = "https://atenet-router.ate-system.svc.cluster.local"

// axRouterTLSFlagsSet reports whether any router mTLS flag differs from
// its default.
func (f *flags) axRouterTLSFlagsSet() bool {
	return f.axRouterBundle != axsink.DefaultRouterCredentialBundle ||
		f.axRouterTrust != axsink.DefaultRouterTrustBundle ||
		f.axRouterName != axsink.DefaultRouterServerName
}

// validateAXRouterTLS checks the router transport flags against the
// router URL's scheme (docs/ax-sink-design.md "The router"): https with a
// credential bundle is mutual TLS, https without one is one-way TLS on the
// system roots, http is plaintext. A flag that the chosen mode would
// silently ignore is a usage error, so nobody believes they configured
// mTLS on a connection that does not use it. Nothing is read from disk
// here; a missing mount fails when the sink is built.
func (f *flags) validateAXRouterTLS() error {
	u, err := url.Parse(f.axRouterURL)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return emit.UsageErrorf("--ax-router-url must be an http:// or https:// URL with a host (got %q)", redactedURL(f.axRouterURL))
	}
	switch {
	case u.Scheme == "http" && f.axRouterTLSFlagsSet():
		return emit.UsageErrorf("--ax-router-credential-bundle, --ax-router-trust-bundle and --ax-router-server-name need an https --ax-router-url: an http router is plaintext")
	case u.Scheme == "https" && f.axRouterBundle == "" && (f.axRouterTrust != axsink.DefaultRouterTrustBundle || f.axRouterName != axsink.DefaultRouterServerName):
		return emit.UsageErrorf("--ax-router-trust-bundle and --ax-router-server-name need --ax-router-credential-bundle: without a client certificate the router is verified against the system roots and the URL's host")
	case u.Scheme == "https" && f.axRouterBundle != "" && f.axRouterTrust == "":
		return emit.UsageErrorf("--ax-router-trust-bundle is required with --ax-router-credential-bundle: the router's CA is cluster-internal, and the system roots would not verify it")
	}
	return nil
}

// validate checks flag combinations after parse. Called once from
// main so misconfig fails before any network / API touching.
func (f *flags) validate() error {
	if f.kubeQPS <= 0 {
		return fmt.Errorf("--kube-qps must be > 0 (got %v)", f.kubeQPS)
	}
	if f.kubeBurst < 1 {
		return fmt.Errorf("--kube-burst must be >= 1 (got %d)", f.kubeBurst)
	}
	// Agent sink (--sink): validated first — the daemon-flag
	// requirements below are sink-conditional. A typo'd sink name is a
	// config error in every mode, like --sources.
	switch f.sink {
	case sinkCoreAgent, sinkWebhook, sinkAX:
	default:
		return fmt.Errorf("--sink must be core-agent, webhook or ax (got %q)", f.sink)
	}
	if f.sink == sinkAX {
		if !f.dryRun && f.axServer == "" {
			return errors.New("--ax-server is required with --sink=ax (unless --dry-run)")
		}
		if !f.dryRun && f.axTaskTemplate == "" {
			return errors.New("--ax-task-template is required with --sink=ax (unless --dry-run)")
		}
		if !f.dryRun && f.tokenEnv == "" {
			return errors.New("--token-env is required with --sink=ax: it authenticates to the agent's session API inside each task (unless --dry-run)")
		}
		if strings.HasSuffix(f.axRouterURL, "/") {
			return fmt.Errorf("--ax-router-url must not end with '/' (got %q)", redactedURL(f.axRouterURL))
		}
		if f.axTaskScope != axScopeIncident && f.axTaskScope != axScopeCluster {
			return fmt.Errorf("--ax-task-scope must be incident or cluster (got %q)", f.axTaskScope)
		}
		if f.axWatchboardTaskTemplate != "" && f.axTaskScope != axScopeIncident {
			return emit.UsageErrorf("--ax-watchboard-task-template is only valid with --ax-task-scope=incident: --ax-task-scope=cluster runs incidents and the watchboard in one shared task per cluster")
		}
		// A CA file or per-RPC bearer token without TLS is refused at startup.
		if f.axCAFile != "" && !f.axServerTLS {
			return emit.UsageErrorf("--ax-ca-file needs --ax-server-tls: the CA verifies the AX API's TLS certificate")
		}
		if f.axTokenEnv != "" && !f.axServerTLS {
			return emit.UsageErrorf("--ax-token-env needs --ax-server-tls: per-RPC bearer credentials require TLS transport")
		}
		if err := f.validateAXRouterTLS(); err != nil {
			return err
		}
		// Each incident gets its own session, so there is no shared one.
		if f.mode != "per-incident" {
			return fmt.Errorf("--sink=ax always opens a session per incident (got --mode=%s)", f.mode)
		}
		if f.targetSession != "" {
			return errors.New("--target-session is not valid with --sink=ax: each incident opens its own session in its own task")
		}
		if f.daemonURL != "" {
			return errors.New("--daemon-url is not valid with --sink=ax: the agent is reached through --ax-router-url")
		}
	} else if f.axServer != "" || f.axTaskTemplate != "" || f.axRouterURL != defaultAXRouterURL || f.axTaskScope != axScopeIncident {
		return errors.New("--ax-server, --ax-task-template, --ax-router-url and --ax-task-scope are only valid with --sink=ax")
	} else if f.axWatchboardTaskTemplate != "" {
		return emit.UsageErrorf("--ax-watchboard-task-template is only valid with --sink=ax")
	} else if f.axServerTLS || f.axCAFile != "" {
		return emit.UsageErrorf("--ax-server-tls and --ax-ca-file are only valid with --sink=ax")
	} else if f.axTokenEnv != "" {
		return emit.UsageErrorf("--ax-token-env is only valid with --sink=ax")
	} else if f.axRouterTLSFlagsSet() {
		return emit.UsageErrorf("--ax-router-credential-bundle, --ax-router-trust-bundle and --ax-router-server-name are only valid with --sink=ax")
	}
	if f.sink == sinkWebhook {
		if !f.dryRun && f.sinkURL == "" {
			return errors.New("--sink-url is required with --sink=webhook (unless --dry-run)")
		}
		if strings.HasSuffix(f.sinkURL, "/") {
			return fmt.Errorf("--sink-url must not end with '/' (got %q)", redactedURL(f.sinkURL))
		}
		// core-agent session concepts make no sense against a generic
		// receiver: reject loudly instead of silently ignoring them.
		// --mode's default value is accepted (it is a no-op: the
		// webhook sink always opens one incident per signal).
		if f.mode != "per-incident" {
			return fmt.Errorf("--mode is a core-agent session concept: --sink=webhook always opens per-incident webhook incidents (got --mode=%s)", f.mode)
		}
		if f.targetSession != "" {
			return errors.New("--target-session is a core-agent session concept: not valid with --sink=webhook")
		}
		if f.owner != "" {
			return errors.New("--owner is a core-agent session concept (X-Asserted-Caller on POST /sessions): not valid with --sink=webhook")
		}
	} else {
		if f.sinkURL != "" {
			return errors.New("--sink-url is only valid with --sink=webhook")
		}
		if f.sinkTokenEnv != "" {
			return errors.New("--sink-token-env is only valid with --sink=webhook (the core-agent sink authenticates via --token-env)")
		}
	}
	if !f.dryRun && f.sink == sinkCoreAgent && f.daemonURL == "" {
		return errors.New("--daemon-url is required (unless --dry-run)")
	}
	if !f.dryRun && f.sink == sinkCoreAgent && f.tokenEnv == "" {
		return errors.New("--token-env is required (unless --dry-run)")
	}
	if strings.HasSuffix(f.daemonURL, "/") {
		return fmt.Errorf("--daemon-url must not end with '/' (got %q)", f.daemonURL)
	}
	// Multi-cluster (issue #208): --clusters / --clusters-from opt one
	// process into watching several clusters. Mutually exclusive; the
	// per-cluster identity comes from the pair name or discovery, so the
	// scalar single-cluster flags don't apply. --dedup-persist (#386)
	// and --store (#410) are both per-cluster state, and resolveRunners
	// gives each runner its own file derived from the flag value as a
	// stem, so neither is refused any more.
	if f.clusters != "" && f.clustersFrom != "" {
		return errors.New("--clusters and --clusters-from are mutually exclusive: list endpoints OR discover them, not both")
	}
	if f.clusters != "" || f.clustersFrom != "" {
		if f.clusterName != "" {
			return errors.New("--cluster-name is per-cluster in multi-cluster mode: names come from --clusters pairs or discovery, not this flag")
		}
		if f.kubeconfig != "" {
			return errors.New("--kubeconfig is not used in multi-cluster mode: a cloud fleet is reached kubeconfig-free via the provider (GKE: ADC over the DNS endpoint), and a kubeconfig fleet names its file in the flag that selects it — --clusters-from=kubeconfig:<path>")
		}
		if f.inCluster {
			return errors.New("--in-cluster is not used in multi-cluster mode: clusters are reached with the cloud provider's own credentials or a kubeconfig context's, not the local service account")
		}
		if f.clusters != "" {
			if _, err := clusterfleet.ParseClusters(f.clusters); err != nil {
				return err
			}
		}
		if f.clustersFrom != "" {
			if _, err := clusterfleet.ParseScopes(f.clustersFrom); err != nil {
				return err
			}
		}
	}
	// Sources are validated before the mode switch's dry-run early
	// return: a typo'd source name is a config error in every mode.
	// "auto" is the whole value or absent — mixing it with named
	// sources is ambiguous (is the name a floor, a pin, or a typo?)
	// and rejected loudly rather than guessed at.
	names := splitCSV(f.sources)
	if len(names) == 0 {
		return fmt.Errorf("--sources must enable at least one source (known: %s; or auto)", strings.Join(knownSources, ", "))
	}
	if slices.Contains(names, autoValue) {
		if len(names) != 1 {
			return fmt.Errorf("--sources: auto cannot be combined with named sources (got %q) — use auto alone, or pin an explicit list", f.sources)
		}
		f.sources = autoValue
	} else {
		for _, name := range names {
			if !slices.Contains(knownSources, name) {
				return fmt.Errorf("--sources: unknown source %q (known: %s; or auto)", name, strings.Join(knownSources, ", "))
			}
		}
	}
	// Watch scope (#407): a usage error (exit 2) in every mode.
	if err := f.validateWatchScope(); err != nil {
		return err
	}
	// Storm mode (§7.5): normalize the bool-era aliases first so the
	// rest of startup switches on exactly three values.
	switch f.storm {
	case "true":
		f.storm = stormOn
	case "false":
		f.storm = stormOff
	case stormAuto, stormOn, stormOff:
	default:
		return fmt.Errorf("--storm must be auto, on, or off (got %q; true/false are aliases for on/off, and bare --storm is no longer valid — write --storm=on)", f.storm)
	}
	// Rollout / saturation bounds (§7.2 rows 3–4): config errors in
	// every mode, like --sources itself, even when the sources are
	// disabled — a nonsensical value is a typo worth failing.
	if f.rolloutObserve <= 0 {
		return errors.New("--rollout-observe must be > 0")
	}
	if f.saturationInterval <= 0 {
		return errors.New("--saturation-interval must be > 0")
	}
	if f.saturationWindow <= f.saturationInterval {
		return errors.New("--saturation-window must be > --saturation-interval (the regression needs a window of samples)")
	}
	if f.saturationWarn <= 0 {
		return errors.New("--saturation-warn must be > 0")
	}
	// Degradation / expiry thresholds (§7.2 rows 5–6): config errors in
	// every mode, like the storm bounds, even when the sources are
	// disabled — a nonsensical value is a typo worth failing.
	if f.degradationWindow <= 0 {
		return errors.New("--degradation-window must be > 0")
	}
	if f.degradationDrop <= 0 || f.degradationDrop > 1 {
		return errors.New("--degradation-drop must be in (0, 1]")
	}
	if f.expiryInterval <= 0 {
		return errors.New("--expiry-interval must be > 0")
	}
	if f.unhealthyStartupGrace < 0 {
		return errors.New("--unhealthy-startup-grace must be >= 0")
	}
	if f.expiryACMEGrace <= 0 {
		return errors.New("--expiry-acme-grace must be > 0")
	}
	if f.expiryWarn < expiry.CriticalWindow {
		return fmt.Errorf("--expiry-warn must be >= the design-fixed critical threshold (%s)", expiry.CriticalWindow)
	}
	// Capacity knobs (§7.2 row 7): config errors in every mode, like
	// the other source thresholds, even when the source is disabled.
	if f.capacityPoll <= 0 {
		return errors.New("--capacity-poll must be > 0")
	}
	if f.pendingAge <= 0 {
		return errors.New("--pending-age must be > 0")
	}
	// Gateway knob (§7.2 gateway row, #168): config error in every mode,
	// like the other source thresholds, even when the source is disabled.
	if f.gatewayGrace <= 0 {
		return errors.New("--gateway-grace must be > 0")
	}
	// Quota knobs (§7.2 row 8): config errors in every mode, like the
	// other source thresholds, even when the source is disabled.
	if f.quotaPoll <= 0 {
		return errors.New("--quota-poll must be > 0")
	}
	if f.quotaWindow <= 0 {
		return errors.New("--quota-window must be > 0")
	}
	if f.quotaWarn <= 0 || f.quotaWarn >= 1 {
		return errors.New("--quota-warn must be in (0, 1)")
	}
	// Token-burn knobs (§7.2 row 9, §12): config errors in every
	// mode, like the other source thresholds, even when the source
	// is disabled.
	if f.appLogsInterval <= 0 {
		return errors.New("--app-logs-interval must be > 0")
	}
	if f.appLogsWindow < 5*time.Minute {
		return errors.New("--app-logs-window must be >= 5m (a surge needs 3 elevated minutes spanning 4, and the current minute is still filling)")
	}
	if f.appLogsMinBaseline <= 0 {
		return errors.New("--app-logs-min-baseline must be > 0")
	}
	if f.appLogsQPS <= 0 {
		return errors.New("--app-logs-qps must be > 0")
	}
	if f.tokenPoll <= 0 {
		return errors.New("--token-poll must be > 0")
	}
	if f.burnMultiple <= 1 {
		return errors.New("--burn-multiple must be > 1 (a multiple at or below the baseline would fire on every session)")
	}
	if f.burnETA <= 0 {
		return errors.New("--burn-eta must be > 0")
	}
	if f.tokenBudgetUSD < 0 {
		return errors.New("--token-budget-usd must be >= 0 (0 = budget unknown)")
	}
	if strings.HasSuffix(f.tokenEndpoint, "/") {
		return fmt.Errorf("--token-endpoint must not end with '/' (got %q)", f.tokenEndpoint)
	}
	// The token-burn source needs a cost-stack endpoint: normally
	// --daemon-url (the §3 boundary rides the same daemon the
	// injector talks to), so this only bites --dry-run runs, which
	// skip --daemon-url — same loud-config posture as everything
	// above. With --sink=webhook the source never runs (it requires
	// the core-agent sink; buildSources idles it with a loud startup
	// message), so the endpoint requirement doesn't apply.
	if f.sink == sinkCoreAgent && f.sourceEnabled(tokenburn.Name) && f.tokenEndpoint == "" && f.daemonURL == "" {
		return fmt.Errorf("--sources: %s requires --daemon-url or --token-endpoint (the §12 cost stack is the core-agent daemon's attach API)", tokenburn.Name)
	}
	// Storm bounds are validated before the mode switch's dry-run
	// early return, like --sources: a nonsensical value is a config
	// error in every mode.
	if f.stormWindow < 0 {
		return errors.New("--storm-window must be >= 0 (0 disables storm correlation)")
	}
	if f.stormMin < 2 {
		return errors.New("--storm-min must be >= 2 (a storm of one is an incident)")
	}
	// Mined-key bounds (#225). 0 resolves here rather than at the
	// correlator so --print-config and the docs generator show the
	// threshold that will actually apply.
	if f.stormMineMin < 0 {
		return errors.New("--storm-mine-min must be >= 0 (0 means auto)")
	}
	if f.stormMineMin == 0 {
		f.stormMineMin = max(engine.DefaultMinedMin, f.stormMin)
	} else if f.stormMineMin < f.stormMin {
		return fmt.Errorf("--storm-mine-min (%d) must be >= --storm-min (%d): a discovered key must not be cheaper to form than a modelled one", f.stormMineMin, f.stormMin)
	}
	// Severity routing (§7.7): overrides and watchboard bounds are
	// config errors in every mode, like --sources and the storm
	// bounds. (The watchboard itself only runs in per-incident mode.)
	overrides, err := engine.ParseSeverityOverrides(f.severity.values)
	if err != nil {
		return fmt.Errorf("--severity: %w", err)
	}
	f.severityOverrides = overrides
	// Alert-exclude rules (#836): validated at startup (exit 2) before
	// the mode/dry-run early return so missing/malformed files and
	// --mode=shared fail loudly in every mode.
	if f.alertExcludes != "" {
		if f.mode == "shared" {
			return emit.UsageErrorf("--alert-excludes is not valid with --mode=shared: shared mode ignores severity routing and forwards every signal to --target-session")
		}
		rules, raw, aerr := loadAlertExcludesFile(f.alertExcludes)
		if aerr != nil {
			return emit.UsageErrorf("--alert-excludes: %v", aerr)
		}
		f.alertExcludeRules = rules
		f.alertExcludeRaw = raw
	}
	if f.watchboardBatch < 1 {
		return errors.New("--watchboard-batch must be >= 1")
	}
	if f.watchboardFlush <= 0 {
		return errors.New("--watchboard-flush must be > 0")
	}
	if f.watchboardRotate < 1 {
		return errors.New("--watchboard-rotate must be >= 1")
	}
	// Enrichment (§7.6): config errors in every mode, like the storm
	// and watchboard bounds. (The stage itself only runs in
	// per-incident mode.)
	if !enrichPolicies[f.enrich] {
		return fmt.Errorf("--enrich must be critical, warning, or off (got %q)", f.enrich)
	}
	if f.enrichCap < 1 {
		return errors.New("--enrich-cap must be >= 1")
	}
	// A floor well above any conceivable identity-only payload: below it
	// the fit would truncate every message to nothing (or fail to fit at
	// all), which is not a configuration anyone means to ask for.
	if f.injectMaxBytes < 1024 {
		return errors.New("--inject-max-bytes must be >= 1024")
	}
	if f.enrichLogLines < 1 {
		return errors.New("--enrich-log-lines must be >= 1")
	}
	if f.enrichTimeout <= 0 {
		return errors.New("--enrich-timeout must be > 0")
	}
	if _, err := state.ParseListSelection(f.enrichLists); err != nil {
		return fmt.Errorf("--enrich-lists: %w", err)
	}
	// Occurrence store (§9.1): bounds are config errors in every mode,
	// like the storm / watchboard / enrichment bounds, even when
	// --store is unset — a nonsensical value is a typo worth failing.
	if f.storeTTL <= 0 {
		return errors.New("--store-ttl must be > 0")
	}
	if f.storeMaxMB < 1 {
		return errors.New("--store-max-mb must be >= 1")
	}
	if f.triageRegressFactor != 0 && f.triageRegressFactor < 2 {
		return errors.New("--triage-regress-factor must be >= 2 (a factor of 1 would fire on the first duplicate; 0 disables)")
	}
	if f.distillInterval < 0 {
		return errors.New("--distill-interval must be >= 0 (0 disables distillation)")
	}
	if f.graphSnapshotInterval <= 0 {
		return errors.New("--graph-snapshot-interval must be > 0")
	}
	if f.failedSchedulingMinCount < 1 {
		return errors.New("--failedscheduling-min-count must be >= 1 (1 disables the count backstop)")
	}
	if f.failedSchedulingMinSpan < 0 {
		return errors.New("--failedscheduling-min-span must be >= 0 (0 disables the span backstop)")
	}
	if f.scaleUpHold < 0 {
		return errors.New("--scaleup-hold must be >= 0 (0 disables the TriggeredScaleUp hold)")
	}
	if f.settle < 0 {
		return errors.New("--settle must be >= 0 (0 disables the settle gate)")
	}
	switch f.mode {
	case "per-incident":
		if f.dryRun {
			return nil
		}
		if f.sink == sinkCoreAgent && f.owner == "" {
			return errors.New("--owner is required in per-incident mode (must match a proxy identity in the daemon's users.json)")
		}
	case "shared":
		if f.targetSession == "" {
			return errors.New("--target-session is required in shared mode")
		}
	default:
		return fmt.Errorf("--mode must be per-incident or shared (got %q)", f.mode)
	}
	if f.dedupWindow <= 0 {
		return errors.New("--dedup-window must be > 0")
	}
	if f.recoveryStableFor < 0 {
		return errors.New("--recovery-stable-for must be >= 0 (0 disables recovery tracking)")
	}
	if f.snapshotInterval < 0 {
		return errors.New("--snapshot-interval must be >= 0")
	}
	if f.accessRecheck < 0 {
		return errors.New("--access-recheck must be >= 0 (0 disables the §11 capability re-check)")
	}
	return nil
}

// stormEnabled reports whether §7.5 storm correlation is on:
// --storm resolved (or set) to on AND a non-zero correlation window.
// Meaningful only after resolveAutoDefaults has replaced a --storm=auto
// with its resolution — before that, auto reads as not-enabled.
func (f *flags) stormEnabled() bool { return f.storm == stormOn && f.stormWindow > 0 }

// sourcesAuto reports whether --sources is the auto sentinel value,
// i.e. startup must resolve the portable set before building sources.
func (f *flags) sourcesAuto() bool { return f.sources == autoValue }

// knownSources are the --sources names, in the §7.2 table order.
var knownSources = []string{k8sevents.Name, objectstate.Name, rollout.Name, workload.Name, autoscaling.Name, saturation.Name, degradation.Name, expiry.Name, capacity.Name, ingress.Name, gateway.Name, quota.Name, notifications.Name, tokenburn.Name, applogs.Name}

// sourceEnabled reports whether --sources names the given source.
func (f *flags) sourceEnabled(name string) bool {
	return slices.Contains(splitCSV(f.sources), name)
}

// severityFlag is the repeatable --severity flag: each occurrence is
// kept verbatim and parsed (additively) by
// engine.ParseSeverityOverrides in validate().
type severityFlag struct {
	values []string
}

func (v *severityFlag) String() string { return strings.Join(v.values, ",") }

func (v *severityFlag) Set(s string) error {
	v.values = append(v.values, s)
	return nil
}

// Get makes severityFlag a flag.Getter so FlagInventory can type the
// flag ([]string → "repeatable") without special-casing its name.
func (v *severityFlag) Get() any { return v.values }

// splitCSV parses a comma-separated flag value. Empty strings after
// split are dropped; whitespace around values trimmed.
func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
