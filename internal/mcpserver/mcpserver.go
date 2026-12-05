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

// Package mcpserver serves the registered read-path checks as MCP
// tools (DESIGN.md §4.3): every non-hidden checks.Command becomes one
// tool whose name is the command's MCPName, whose description is the
// command's §4.4.1 micro-skill metadata, and whose input schema is
// derived mechanically from the same FlagSpecs that generate --help.
// New commands appear on this surface by registering — no wiring here.
//
// It lives under internal/ (not pkg/) deliberately: like
// internal/watch it implements a lookout subcommand, it is not one of
// lookout's contracts (those are the inject wire shape, the signal
// schema, and the CLI/MCP output contract — not this package's Go
// API), and the package name would otherwise collide with the SDK's
// own mcp package at every import site.
//
// Tool calls run the command in-process through the same emit.Run
// envelope as the CLI: identical flag parsing, --timeout enforcement,
// summary line, and the §6.5 sanitizer on every emitted finding —
// nothing on this surface bypasses it. The one difference is size: a
// result over --max-response-bytes is cut at a finding-line boundary
// with its summary line rewritten to say so (fitResponse, #747). Exit codes map per §4.2:
// 0 → the stdout payload as the tool result text, 1 → a tool error
// carrying the stderr diagnostics, 2 → a JSON-RPC invalid-params
// error.
package mcpserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/client-go/rest"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/cloud"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/kube"
)

const defaultMaxConcurrentCalls = 8

// Option adjusts how a server is built. Options are variadic rather
// than parameters so that adding the next one does not touch every
// call site.
type Option func(*config)

type config struct {
	// tools, when non-nil, is the set of MCP tool names to advertise
	// (ResolveTools). nil means every non-hidden command — the
	// default, and what every caller that does not care gets.
	tools map[string]bool
	// views are the profiles the selection named (ResolveViews). They
	// select each command's profile view (#884): which parameters its
	// schema leaves out and which summary it leads with. They do not
	// select tools; tools does.
	views Views
	// log, when non-nil, receives one line per tool call. A nil log
	// is the no-op default; AccessLog's methods tolerate it.
	log *AccessLog
	// Operator-pinned host file paths and cluster selection applied to
	// every tool invocation instead of exposed in MCP input schemas.
	kubeconfig     string
	context        string
	googleAuth     string
	exemptions     string
	store          string
	report         string
	maxConcurrency int
	// google, when non-nil, is Google-token mode: every call runs as its
	// caller, and perCaller bounds each caller's calls in flight.
	google    *GoogleAuth
	perCaller *callerLimit
	// workloads, when non-nil, admits workload callers from the mTLS
	// listener (#701), each limited to what the --workload-rules grant.
	workloads *WorkloadAuth
	// clusters, when non-nil, is multi-cluster mode (#700): every tool
	// takes a cluster argument, resolved here per call.
	clusters *Clusters
	// localCluster is the canonical name of the cluster lookout runs in,
	// the one cluster a Local command may target; "" when unknown.
	localCluster   string
	localClusterFn func(context.Context) string
	localOnce      *sync.Once
	localResolved  *string
	// maxPerCluster caps one cluster's calls in flight; 0 derives it from
	// the global limit and the size of the cluster set.
	maxPerCluster   int
	queuePerCluster *bool
	perCluster      *callerLimit
	// maxResponseBytes caps a successful tool result (#747); 0 means
	// no cap. See fitResponse.
	maxResponseBytes int
	server           *mcp.Server
}

// WithLocalCluster names the cluster lookout runs in (project/location/
// name), the only one a Local command such as net probe may target on a
// multi-cluster endpoint. Without it, Local commands are refused there.
func WithLocalCluster(canonical string) Option {
	return func(c *config) { c.localCluster = canonical }
}

// WithLocalClusterFunc resolves the local cluster name lazily on the first
// invocation of a Local command so startup stays completely offline (#858).
func WithLocalClusterFunc(fn func(context.Context) string) Option {
	return func(c *config) { c.localClusterFn = fn }
}

// WithGoogleAuthMode pins --google-auth for every tool invocation (#858).
func WithGoogleAuthMode(mode string) Option {
	return func(c *config) { c.googleAuth = strings.TrimSpace(mode) }
}

func (c config) resolveLocalCluster(ctx context.Context) string {
	if c.localCluster != "" {
		return c.localCluster
	}
	if c.localClusterFn == nil || c.localOnce == nil || c.localResolved == nil {
		return ""
	}
	c.localOnce.Do(func() {
		*c.localResolved = c.localClusterFn(ctx)
	})
	return *c.localResolved
}

// WithMaxConcurrencyPerCluster caps each cluster's calls in flight on a
// multi-cluster endpoint, so one slow or wedged API server cannot hold
// every global slot. Zero (the default) is the global limit divided by
// the number of clusters, at least 2.
func WithMaxConcurrencyPerCluster(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.maxPerCluster = n
		}
	}
}

// WithQueuePerCluster configures whether non-HTTP calls past a cluster's
// per-cluster concurrency limit wait for a slot (respecting ctx) instead
// of failing fast (#867). Serve enables queueing automatically on the
// single-caller stdio transport unless explicitly disabled here; HTTP
// listeners always fail fast regardless of this option so one slow
// cluster cannot wedge a shared multi-tenant endpoint.
func WithQueuePerCluster(enabled bool) Option {
	return func(c *config) {
		b := enabled
		c.queuePerCluster = &b
	}
}

func (c config) queuesPerCluster(ctx context.Context) bool {
	if isHTTPRequest(ctx) {
		return false
	}
	if c.queuePerCluster != nil {
		return *c.queuePerCluster
	}
	return isStdioServer(c.server)
}

// clusterLimit is the per-cluster cap for a set of n clusters.
func (c config) clusterLimit(n int) int {
	if c.maxPerCluster > 0 {
		return c.maxPerCluster
	}
	return max(2, c.maxConcurrency/max(1, n))
}

// WithClusters serves several clusters: every tool gains a required
// cluster argument, and k8s_list_clusters names the clusters a caller
// may pass (#700). The server pins no kubeconfig or context in this
// mode; each call reaches its cluster through the directory.
func WithClusters(c *Clusters) Option {
	return func(cfg *config) { cfg.clusters = c }
}

// WithGoogleAuth runs every tool call as its caller, with the caller's own
// Google token (#699). Serve it with ServeOptions.Google set to the same g,
// which puts the token on each request.
func WithGoogleAuth(g *GoogleAuth) Option {
	return func(c *config) { c.google = g }
}

// WithWorkloadAuth applies w's rules to workload callers, who arrive on
// the mTLS listener (#701). Serve it with ServeOptions.Workloads set to
// the same w.
func WithWorkloadAuth(w *WorkloadAuth) Option {
	return func(c *config) { c.workloads = w }
}

// WithViews presents each tool the way the selected profiles view it
// (checks.Command.MCPProfileViews, #884; see Views): parameters the
// views hide are left out of the advertised schema but still accepted
// when passed. nil, the default, presents every tool in full.
func WithViews(v Views) Option {
	return func(c *config) { c.views = v }
}

// WithTools restricts the advertised surface to the named tools.
// A nil or empty set is ignored: the way to advertise nothing is not
// to run a server.
func WithTools(names map[string]bool) Option {
	return func(c *config) {
		if len(names) > 0 {
			c.tools = names
		}
	}
}

// WithAccessLog records one line per tool call to l (issue #281).
// A nil log leaves the server silent, which is the default.
func WithAccessLog(l *AccessLog) Option {
	return func(c *config) { c.log = l }
}

// WithSelection pins --kubeconfig and --context for all MCP tool calls.
// Empty values leave the corresponding flag unset.
func WithSelection(kubeconfig, contextName string) Option {
	return func(c *config) {
		c.kubeconfig = kubeconfig
		c.context = contextName
	}
}

// WithExemptions pins --exemptions=<path> for all MCP tool calls.
func WithExemptions(path string) Option {
	return func(c *config) { c.exemptions = path }
}

// WithStore pins --store=<path> for MCP tool calls that accept a store.
func WithStore(path string) Option {
	return func(c *config) { c.store = path }
}

// WithReport pins --report=<path> for MCP tool calls that accept a report.
func WithReport(path string) Option {
	return func(c *config) { c.report = path }
}

// WithMaxConcurrency bounds concurrent MCP tool executions (default 8).
func WithMaxConcurrency(n int) Option {
	return func(c *config) {
		if n > 0 {
			c.maxConcurrency = n
		}
	}
}

// New builds the MCP server for a registry: one tool per non-hidden
// registered command, picked up automatically from the registry state
// at construction time. WithTools narrows that to a profile or an
// explicit list (issue #280).
func New(reg *checks.Registry, version string, opts ...Option) *mcp.Server {
	var localOnce sync.Once
	var localResolved string
	cfg := config{
		maxConcurrency:   defaultMaxConcurrentCalls,
		maxResponseBytes: DefaultMaxResponseBytes,
		localOnce:        &localOnce,
		localResolved:    &localResolved,
	}
	for _, o := range opts {
		o(&cfg)
	}
	sem := make(chan struct{}, cfg.maxConcurrency)
	if cfg.google != nil || cfg.workloads != nil {
		cfg.perCaller = newCallerLimit(defaultMaxConcurrentPerCaller)
	}
	if cfg.clusters != nil {
		cfg.perCluster = newCallerLimit(cfg.maxConcurrency)
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "lookout", Version: version}, nil)
	cfg.server = server
	multi := cfg.clusters != nil
	if multi {
		server.AddTool(listClustersTool(), listClustersHandler(cfg, sem))
	}
	flags := ServerFlags{Exemptions: cfg.exemptions, Store: cfg.store}
	cmds := AdvertisedFor(reg, cfg.tools, flags)
	if gc := glossaryCommands(cmds); len(gc) > 0 {
		server.AddTool(explainFieldsTool(gc), explainFieldsHandler(gc, cfg))
	}
	for _, c := range cmds {
		server.AddTool(&mcp.Tool{
			Name:        c.MCPName,
			Description: toolDescription(c, cfg.views),
			InputSchema: toolSchema(c, multi, cfg.views),
			// Most of this surface is the read path (§4.3) and stays
			// ReadOnlyHint:true. A command that mutates state (c.Writes
			// — the §9.4 triage-status upsert) is advertised
			// non-read-only so a convention-following client does not
			// auto-approve it as a read (issue #105).
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: !c.Writes},
		}, handler(c, cfg, sem))
	}
	if cfg.google != nil {
		// Serve checks this before putting the Google HTTP layer in front
		// of a server: only this one reads each caller's token.
		cfg.google.server = server
	}
	if cfg.workloads != nil {
		// Likewise for the mTLS listener: only this server applies the
		// workload rules.
		cfg.workloads.server = server
	}
	return server
}

// Advertised returns the commands a server built with this selection
// serves, in registry order. It is exported because the tool list is
// worth inspecting without standing a server up — `lookout mcp
// --list-tools` prints it, and the profile tests assert on it.
//
// A Privileged command (`net probe-from`, DESIGN §5 amendment of
// 2026-10-07) is served only when the selection names it explicitly,
// which only EnablePrivileged does: the nil "everything" selection
// leaves it out, and ResolveTools never puts it in.
func Advertised(reg *checks.Registry, tools map[string]bool) []checks.Command {
	return advertised(reg, tools, nil)
}

// AdvertisedFor is Advertised filtered by the operator's server-scoped
// path flags: tools declaring checks.Command.MCPRequiresServerFlag are
// omitted when their required flag is unset (#867).
func AdvertisedFor(reg *checks.Registry, tools map[string]bool, flags ServerFlags) []checks.Command {
	return advertised(reg, tools, &flags)
}

func advertised(reg *checks.Registry, tools map[string]bool, flags *ServerFlags) []checks.Command {
	var out []checks.Command
	for _, c := range reg.All() {
		if c.Hidden {
			continue
		}
		if c.Privileged && !tools[c.MCPName] {
			continue
		}
		if flags != nil && !flags.satisfies(c) {
			continue
		}
		if tools != nil && !tools[c.MCPName] {
			continue
		}
		out = append(out, c)
	}
	return out
}

// EnablePrivileged adds one Privileged tool to a selection. It is
// called only for an operator flag on `lookout mcp` (e.g.
// --probe-from-image); no client-supplied selection reaches it. A nil
// selection — the full default surface — is first expanded to that
// surface, so enabling the tool adds it rather than replacing
// everything else.
func EnablePrivileged(reg *checks.Registry, tools map[string]bool, mcpName string) (map[string]bool, error) {
	var found bool
	for _, c := range reg.All() {
		if c.MCPName == mcpName && c.Privileged && !c.Hidden {
			found = true
		}
	}
	if !found {
		return nil, fmt.Errorf("%q is not a registered privileged tool", mcpName)
	}
	out := map[string]bool{}
	if tools == nil {
		for _, c := range Advertised(reg, nil) {
			out[c.MCPName] = true
		}
	} else {
		for name := range tools {
			out[name] = true
		}
	}
	out[mcpName] = true
	return out, nil
}

// errReader rejects any read attempt immediately so no MCP tool call
// (such as k8s_findings_diff where --report defaults to "-") can ever
// read os.Stdin and block or corrupt the stdio JSON-RPC stream.
type errReader struct{}

func (errReader) Read([]byte) (int, error) {
	return 0, errors.New("stdin is not available on the MCP transport; pass explicit arguments instead")
}

func commandAcceptsStore(c checks.Command) bool {
	if c.GraphBacked {
		return true
	}
	for _, f := range c.Flags {
		if f.Name == "store" {
			return true
		}
	}
	return false
}

func commandAcceptsReport(c checks.Command) bool {
	for _, f := range c.Flags {
		if f.Name == "report" {
			return true
		}
	}
	return false
}

func pinnedArgs(c checks.Command, cfg config) []string {
	var out []string
	if cfg.kubeconfig != "" {
		out = append(out, "--kubeconfig="+cfg.kubeconfig)
	}
	if cfg.context != "" {
		out = append(out, "--context="+cfg.context)
	}
	if cfg.googleAuth != "" {
		out = append(out, "--google-auth="+cfg.googleAuth)
	}
	if cfg.exemptions != "" {
		out = append(out, "--exemptions="+cfg.exemptions)
	}
	// On a multi-cluster endpoint --store and --report are stems, and the
	// handler pins each call's cluster's own file instead.
	if cfg.clusters != nil {
		return out
	}
	if cfg.store != "" && commandAcceptsStore(c) {
		out = append(out, "--store="+cfg.store)
	}
	if cfg.report != "" && commandAcceptsReport(c) {
		out = append(out, "--report="+cfg.report)
	}
	return out
}

// handler adapts one command to an MCP tool handler: map the
// arguments back to argv, run in-process under emit.Run with captured
// buffers, and translate the §4.2 exit code.
//
// Every return path goes through record, including the one that never
// reaches emit.Run — a client that keeps sending arguments the schema
// rejects is exactly the thing an access log is for, and it would be
// the one call shape invisible in the log if the argv error returned
// early.
func localClusterMismatch(ctx context.Context, c checks.Command, cfg config, entry clusterEntry) string {
	if !c.Local {
		return ""
	}
	localCluster := cfg.resolveLocalCluster(ctx)
	if entry.canonical == localCluster {
		return ""
	}
	where := "a cluster this server cannot identify"
	if localCluster != "" {
		where = localCluster
	}
	return fmt.Sprintf("lookout %s measures from where lookout runs, which is %s, not %s: its answer would describe the wrong network. lookout net probe-from probes from a pod inside the cluster", c.Name, where, entry.canonical)
}

func entryTarget(entry clusterEntry, restCfg *rest.Config) kube.Target {
	name, proj, loc := entry.ref.Name, entry.ref.Project, entry.ref.Location
	if proj == "" && entry.gkeID != nil {
		name, proj, loc = entry.gkeID.Cluster, entry.gkeID.Project, entry.gkeID.Location
	}
	return kube.Target{
		Name:     name,
		Project:  proj,
		Location: loc,
		Config:   restCfg,
	}
}

func handler(c checks.Command, cfg config, sem chan struct{}) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var cancelServe context.CancelFunc
		ctx, cancelServe = bindServeContext(ctx, cfg.server)
		defer cancelServe()
		if cfg.googleAuth != "" {
			ctx = cloud.WithGoogleAuth(ctx, cfg.googleAuth)
		}
		start := cfg.log.now()
		remote := remoteAddrFromContext(ctx)
		caller, cluster := "", ""
		record := func(exit int, text string) {
			cfg.log.RecordFor(caller, cluster, c.MCPName, exit, start, len(text), remote)
		}
		toolError := func(msg string) *mcp.CallToolResult {
			masked := emit.MaskString(msg)
			record(emit.ExitRuntime, masked)
			return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: masked}}}
		}
		// A workload caller (#701) arrived on the mTLS listener with a
		// verified client certificate; the rules say what it may call.
		var wl *workloadCall
		if wc, ok := workloadCallerOf(req); ok {
			caller = wc.Identity
			if cfg.workloads == nil {
				// Unreachable for the mTLS listener, which Serve refuses
				// without rules; a client-credentials client is refused at
				// startup without them. Never run such a call as lookout
				// without its rules.
				return toolError("lookout " + c.Name + ": " + caller + " is not granted " + c.MCPName + ": this server has no --workload-rules"), nil
			}
			call, err := cfg.workloads.allowTool(wc, c)
			if err != nil {
				return toolError("lookout " + c.Name + ": " + err.Error()), nil
			}
			wl = call
			release, ok := cfg.perCaller.acquire(caller)
			if !ok {
				return toolError(fmt.Sprintf("lookout %s: %s already has %d calls in flight; retry when one finishes",
					c.Name, caller, cfg.perCaller.max)), nil
			}
			defer release()
			// Records the call writes (triage status recorded_by, acks)
			// name the workload.
			ctx = kube.WithCallerName(ctx, caller)
			ctx = withDynamicAllow(ctx, wl.allowsClusterID)
		} else if cfg.google != nil {
			// Read the caller from the request, not the context: the
			// token is the one this HTTP request carried
			// (mcpauth.TokenSource).
			id, ts, err := cfg.google.caller(ctx, req, c)
			caller = id.Email
			if err != nil {
				return toolError("lookout " + c.Name + ": " + err.Error()), nil
			}
			release, ok := cfg.perCaller.acquire(caller)
			if !ok {
				return toolError(fmt.Sprintf("lookout %s: %s already has %d calls in flight; retry when one finishes",
					c.Name, caller, cfg.perCaller.max)), nil
			}
			defer release()
			ctx = kube.WithCallerName(kube.WithCallerToken(ctx, ts), caller)
		}
		rawArgs := req.Params.Arguments
		var clusterArgs []string
		endpoint := ""
		if cfg.clusters != nil {
			rest, name, err := takeCluster(rawArgs)
			if err != nil {
				record(emit.ExitUsage, err.Error())
				return nil, invalidParams(err.Error())
			}
			entry, err := cfg.clusters.Choose(ctx, caller, name)
			var choice *choiceError
			if errors.As(err, &choice) {
				// Ask the person when the client can be asked (a session
				// that advertised elicitation), and read their answer on
				// the retry; otherwise the error names the candidates, so
				// the model can choose rather than guess.
				if picked, answered := clusterAnswer(req); answered {
					if picked != "" {
						entry, err = cfg.clusters.Choose(ctx, caller, picked)
					}
				} else if len(choice.candidates) > 0 && clientCanBeAsked(req.Session) {
					cfg.log.record(callRecord{caller: caller, tool: c.MCPName, exit: emit.ExitData,
						start: start, bytes: 0, remote: remote, elicit: clusterProperty})
					return askForCluster(c.Name, choice), nil
				}
			}
			if errors.As(err, &choice) {
				record(emit.ExitUsage, choice.msg)
				return nil, invalidParams(choice.msg)
			}
			if err != nil {
				return toolError("lookout " + c.Name + ": " + err.Error()), nil
			}
			cluster = entry.canonical
			if wl != nil {
				if err := cfg.workloads.allowCluster(wl, entry); err != nil {
					return toolError("lookout " + c.Name + ": " + err.Error()), nil
				}
				endpoint = entry.ref.Endpoint
			}
			if msg := localClusterMismatch(ctx, c, cfg, entry); msg != "" {
				return toolError(msg), nil
			}
			var releaseCluster func()
			limit := cfg.clusterLimit(entry.setSize)
			if cfg.queuesPerCluster(ctx) {
				var err error
				releaseCluster, err = cfg.perCluster.waitAcquireUpTo(ctx, entry.canonical, limit)
				if err != nil {
					return toolError("lookout " + c.Name + ": " + err.Error()), nil
				}
			} else {
				var ok bool
				releaseCluster, ok = cfg.perCluster.acquireUpTo(entry.canonical, limit)
				if !ok {
					return toolError(fmt.Sprintf("lookout %s: cluster %s already has %d calls in flight on this endpoint; retry when one finishes",
						c.Name, entry.name, limit)), nil
				}
			}
			defer releaseCluster()
			// Each cluster's store and report are its own files, named the
			// way a multi-cluster watch names them; a cluster whose name
			// repeats in the set has none.
			if entry.storeName != "" {
				if cfg.store != "" && commandAcceptsStore(c) {
					clusterArgs = append(clusterArgs, "--store="+emit.PerClusterPath(cfg.store, entry.storeName))
				}
				if cfg.report != "" && commandAcceptsReport(c) {
					clusterArgs = append(clusterArgs, "--report="+emit.PerClusterPath(cfg.report, entry.storeName))
				}
			}
			restCfg, err := cfg.clusters.Config(ctx, entry)
			if err != nil {
				return toolError(fmt.Sprintf("lookout %s: cluster %s: %v", c.Name, entry.name, err)), nil
			}
			ctx = kube.WithTarget(ctx, entryTarget(entry, restCfg))
			// A command that labels what it stores by cluster (findings
			// diff) is given the canonical name, which does not change
			// with who is asking.
			if commandHasFlag(c, "cluster") {
				clusterArgs = append(clusterArgs, "--cluster="+entry.canonical)
			}
			rawArgs = rest
		}
		if wl != nil {
			// After the cluster is chosen: discovery and the cluster's
			// cached config are lookout's, and only the reads this call
			// makes run as the rule's service account, if it names one.
			var err error
			if ctx, err = cfg.workloads.readAs(ctx, wl, endpoint); err != nil {
				return toolError("lookout " + c.Name + ": " + err.Error()), nil
			}
		}
		args, err := argv(c, rawArgs, cfg.views)
		if err != nil {
			msg := err.Error()
			if cfg.clusters != nil {
				msg = withClusterAccepted(msg)
			}
			record(emit.ExitUsage, msg)
			return nil, invalidParams(msg)
		}
		if (cfg.google != nil || cfg.clusters != nil) && slices.ContainsFunc(args, func(a string) bool { return strings.HasPrefix(a, "--store-cluster") }) {
			// Which cluster's store a call reads is the operator's choice:
			// the caller access check asks the cluster this server reads,
			// so it cannot vouch for rows from another cluster's store
			// (namespace names repeat across clusters). On a multi-cluster
			// endpoint the cluster argument already says which.
			msg := "store_cluster is not accepted here: the store a call reads is fixed by the server's operator"
			record(emit.ExitUsage, msg)
			return nil, invalidParams(msg)
		}
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-ctx.Done():
			msg := "lookout " + c.Name + ": " + ctx.Err().Error()
			record(emit.ExitRuntime, msg)
			return &mcp.CallToolResult{
				IsError: true,
				Content: []mcp.Content{&mcp.TextContent{Text: msg}},
			}, nil
		}
		// Server-supplied flags go before the caller's: a positional
		// target ends the caller's argv, and flags after it would not
		// parse.
		fullArgs := append(append(pinnedArgs(c, cfg), clusterArgs...), args...)
		var stdout, stderr bytes.Buffer
		rc := c.RunConfig(&stdout, &stderr)
		rc.Stdin = errReader{}
		rc.OmitHelpHint = true
		switch code := emit.Run(ctx, rc, fullArgs); code {
		case emit.ExitData:
			// Cut an oversize answer here, at a line boundary with the
			// summary rewritten, rather than leave the client to cut it
			// mid-line or refuse it (#747). The access log records what
			// was returned, and how many findings it left out.
			text, dropped := fitResponse(c, args, stdout.String(), cfg.maxResponseBytes)
			cfg.log.record(callRecord{caller: caller, cluster: cluster, tool: c.MCPName, exit: emit.ExitData,
				start: start, bytes: len(text), remote: remote, truncated: dropped})
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: text}},
			}, nil
		case emit.ExitUsage:
			msg := mcpUsageDiagnostics(c, &stderr)
			record(emit.ExitUsage, msg)
			return nil, invalidParams(msg)
		default: // emit.ExitRuntime
			// A tool error, not a protocol error: the model must
			// see the diagnostics to self-correct (MCP spec).
			msg := diagnostics(c, &stderr)
			record(emit.ExitRuntime, msg)
			return &mcp.CallToolResult{
				IsError: true,
				Content: []mcp.Content{&mcp.TextContent{Text: msg}},
			}, nil
		}
	}
}

// invalidParams wraps a message as the JSON-RPC invalid-params error
// (-32602); the SDK returns *jsonrpc.Error values to the client
// verbatim instead of converting them to tool errors.
func invalidParams(msg string) error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: msg}
}

// diagnostics returns the captured stderr, trimmed and sanitized; if a
// failure preceded any diagnostic output, it still names the command
// rather than returning an empty error.
func diagnostics(c checks.Command, stderr *bytes.Buffer) string {
	if s := strings.TrimSpace(stderr.String()); s != "" {
		return emit.MaskString(s)
	}
	return "lookout " + c.Name + ": failed without diagnostics"
}
