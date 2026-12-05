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

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/go-steer/k8s-lookout/internal/fleet"
	"github.com/go-steer/k8s-lookout/internal/mcpserver"
	"github.com/go-steer/k8s-lookout/internal/version"
	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/netprobe"
	"github.com/go-steer/k8s-lookout/pkg/cloud"
)

// lookout mcp registers in the multicall root like watch — it is a
// server, not a check, so it does not belong in the pkg/checks
// registry it serves. Every non-hidden registered command becomes an
// MCP tool automatically (§4.3); commands added later appear here
// with no changes to this file.
func init() {
	// Every probe container `net probe-from` adds records the release
	// that added it (LOOKOUT_PROBE_CLIENT); pkg/ cannot read
	// internal/version, so the binary hands it over.
	netprobe.ClientVersion = "lookout/" + version.Semver()
	register(command{
		name:    "mcp",
		summary: "serve the read-path checks as MCP tools (stdio, or --listen for localhost HTTP)",
		run:     runMCP,
	})
}

const mcpHelp = `Usage: lookout mcp [flags]

Serve every registered read-path check as an MCP tool (§4.3): tool
names are the commands' MCP names (e.g. triage delta →
k8s_triage_delta), input schemas mirror the CLI flags plus a "target"
property where a command takes a positional argument, and tool
results carry the same payload the CLI prints — logfmt findings
terminated by the scanned=/findings=/elapsed= summary line, sanitized
by §6.5. Host file paths and cluster credentials are server-scoped and
never accepted from MCP clients.

Flags:
  --listen=<host:port>  serve streamable HTTP on a loopback address
                        (e.g. 127.0.0.1:8383) instead of stdio.
                        Serves plain HTTP (no TLS) — off-host exposure
                        requires a TLS-terminating reverse proxy in
                        front of lookout mcp. Non-loopback binds are
                        refused unless all three of --allow-non-loopback,
                        --access-log, and an authentication mode
                        (--auth-token-file or --google-client-id) are
                        given (§4.3).
  --allow-non-loopback  opt in to a routable bind. Not enough on its
                        own: a bind flag must not open an
                        unauthenticated cluster-read API.
  --auth-token-file=<p> require this bearer token on every HTTP
                        request; 401 otherwise. One shared token, no
                        authorization — every caller presenting it
                        gets the full advertised surface. Compared in
                        constant time. For per-workload identity and
                        authorization, see --mtls-listen.
  --google-client-id=<ids>
                        Google-token mode (#699): every tool call reads
                        as the person who made it, with their own Google
                        access token, so what they see is what their own
                        Kubernetes RBAC and Cloud IAM allow; lookout's
                        identity reads nothing on their behalf. For a
                        Gemini Enterprise app calling lookout as a Custom
                        MCP Server. The value is the OAuth client ID(s)
                        the data store is configured with; tokens issued
                        to any other client are refused, as are tokens
                        without the cloud-platform scope. Requires
                        --listen, --google-allow and --resource-url;
                        exclusive with --auth-token-file. Serves
                        stateless HTTP and RFC 9728 metadata at
                        /.well-known/oauth-protected-resource/<path>.
                        The cluster must be GKE and reached over https:
                        the caller's token is never sent over plaintext
                        or unverified TLS. Tools whose answers are rows
                        lookout reads as itself (triage status, findings
                        diff/ack, history via --at) show a row only if
                        the caller may list pods in its namespace (all
                        namespaces for a cluster-scoped row), and count
                        the rest as hidden=<n>; live reads are already
                        the caller's own. Callers cannot choose
                        store_cluster, a caller's findings diff never
                        persists, and an ack is recorded as the caller.
                        Upgrade the sentinel first: a write migrates
                        the store, which older binaries then refuse.
  --google-allow=<list> who is let in, comma-separated: exact emails,
                        "@domain" for every account Google says belongs
                        to that Workspace domain (never matched on the
                        email suffix alone), or "group:<group email>"
                        for every member of a Google group, directly or
                        through nested groups (needs
                        --google-groups-service-account).
  --google-allow-write=<list>
                        who may call tools that change state, same
                        syntax: the triage-status write and findings
                        diff/ack (they update the store; the gate also
                        covers their read modes), and k8s_net_probe_from
                        when served. Empty: no caller may. A caller
                        writes triage records only for namespaces they
                        can see, and each record names them
                        (recorded_by).
  --google-groups-service-account=<email>
                        the service account group: entries are checked
                        as, in the Cloud Identity Groups API (-tags
                        gke). It holds the Groups Reader admin role in
                        the groups' Workspace, and lookout's identity
                        needs roles/iam.serviceAccountTokenCreator on
                        it: lookout impersonates it for those calls
                        only, with the read-only groups scope. Required
                        when either list has a group: entry. A verdict
                        is reused for 5 minutes (a group's membership
                        list too, where the edition has no transitive
                        check), so a removal from a group takes effect
                        within about 10 minutes; a Path B sign-in is
                        re-checked when its access token (15 minutes
                        at most) is refreshed.
  --resource-url=<url>  this server's MCP URL exactly as clients reach
                        it (e.g. https://lookout.example.com/mcp); named
                        in the RFC 9728 metadata and every 401.
  --oauth-issuer=<url>  also serve lookout's own OAuth 2.1 authorization
                        server (#702) for generic MCP clients (Claude
                        Code, gemini-cli, IDEs), which discover an
                        authorization server and register with it. Its
                        endpoints share --listen; the value is its
                        public base URL as clients reach it (e.g.
                        https://lookout.example.com). People sign in
                        with Google through it, are admitted by
                        --google-allow, and read as themselves exactly
                        as with a Gemini Enterprise token, which keeps
                        working beside it. Its tokens carry
                        lookout:read (granted unless a client asks for
                        more) and lookout:write: a tool that changes
                        state needs lookout:write as well as
                        --google-allow-write. Requires Google-token
                        mode and:
  --google-client-secret-file=<p>
                        the JSON file the Cloud console downloads for
                        the Google OAuth client people sign in through
                        (usually the --google-client-id client). Its
                        authorized redirect URIs must include
                        <issuer>/callback (printed at startup).
  --oauth-custody=vault|sealed
                        who holds each person's Google grant: the Agent
                        Identity credential vault (vault; -tags gke) or
                        lookout's own refresh token, sealed (sealed).
  --oauth-vault-auth-provider=<name>
                        with vault: the auth provider's resource name,
                        projects/<p>/locations/<l>/authProviders/<n>;
                        lookout's identity needs roles/agentidentity.user
                        on it.
  --oauth-keys-file=<p>, --oauth-keys-secret=<version>
                        exactly one: the keyring that seals every token,
                        code and registered client (one "<id> <base64 of
                        32 random bytes>" line per key, the sealing key
                        first), from a file re-read as it changes, or
                        from a Secret Manager version
                        (projects/<p>/secrets/<s>/versions/latest;
                        -tags gke; secretAccessor for lookout). Every
                        replica needs the same keyring.
  --oauth-clients-file=<p>
                        JSON array of pre-registered clients (client_id,
                        client_secret, redirect_uris, scopes). A
                        client_credentials client is a workload: its
                        identity is client:<client_id>, and
                        --workload-rules (required then) grants it
                        tools, clusters and a service_account.
  --oauth-open-registration
                        let clients register themselves (Dynamic Client
                        Registration and Client ID Metadata Documents),
                        as Claude Code and gemini-cli expect. Off by
                        default: only --oauth-clients-file clients. A
                        self-registered client still signs people in
                        with Google, past --google-allow, after a
                        consent page naming it. Refresh-token reuse is
                        detected per replica.
  --mtls-listen=<host:port>
                        serve workload callers (#701): core-agent
                        daemons, watch-opened incident sessions. A
                        second listener beside --listen (either may run
                        alone) that terminates TLS itself and requires a
                        client certificate in the handshake: a missing
                        or untrusted one is a refused connection. The
                        caller is the certificate's SPIFFE ID (or URI
                        SAN), and --workload-rules decides what it may
                        call. People keep using --listen (through a
                        Gateway, with --google-client-id or
                        --auth-token-file). Routable addresses need
                        --allow-non-loopback and --access-log, like
                        --listen. Verify workloads with one of:
  --tls-cert-file=<p>, --tls-key-file=<p>, --client-ca-file=<p>
                        a standard CA: lookout's own certificate and key
                        (re-read when they change), and the CA bundle
                        client certificates must chain to. The caller's
                        identity is its certificate's single URI SAN.
  --spiffe-trust-domain=<td>
                        SPIFFE: verify each caller's X509-SVID against
                        this trust domain's bundle (GKE workload
                        identity: <project>.svc.id.goog), presenting
                        lookout's own SVID. Credentials and bundle are
                        re-read as they rotate.
  --spiffe-credentials-dir=<dir>
                        where lookout's SVID and the bundle live, in
                        GKE's layout (certificates.pem, private_key.pem,
                        ca_certificates.pem). Default: the GKE managed
                        workload identity mount,
                        /var/run/secrets/workload-spiffe-credentials.
  --workload-rules=<path>
                        YAML rules for workload callers; required with
                        --mtls-listen, and for --oauth-clients-file
                        client-credentials clients (identity
                        client:<client_id>). Each rule matches callers
                        (identities: exact IDs; or trust_domain with an
                        optional path_prefix, SPIFFE only), and grants
                        tools (the --tools syntax), write: true for the
                        tools that change state (refused otherwise, even
                        when named), clusters (required on, and only
                        for, a multi-cluster endpoint; "*" for all), and
                        optionally service_account: the call then reads
                        as that service account through IAM Credentials
                        generateAccessToken (-tags gke; lookout's
                        identity needs Service Account Token Creator on
                        it), never falling back to lookout's own. Rules
                        only grant, and a call needs one rule granting
                        its tool (and cluster). The access log and
                        triage records (recorded_by) name the workload;
                        its store reads are not filtered.
  --kubeconfig=<path>   path to a kubeconfig file pinned for all MCP
                        tool invocations (instead of $KUBECONFIG /
                        ~/.kube/config).
  --context=<name>      kubeconfig context pinned for all MCP tool
                        invocations.
  --clusters=<pairs>    serve several clusters (#700): comma-separated
                        name=endpoint pairs, reached with the GKE
                        provider's credentials (-tags gke). Every tool
                        then takes a required "cluster" argument, and
                        k8s_list_clusters lists the names a caller may
                        pass. Exclusive with --clusters-from,
                        --kubeconfig and --context.
  --clusters-from=<scopes>
                        serve several clusters, discovered: the same
                        scopes as lookout watch, comma-separated and
                        mixable — project[/location], fleet:<host>,
                        folders/<id>, organizations/<id> — or alone,
                        kubeconfig[:<path>] (one cluster per context) or
                        auto ($KUBECONFIG when set, else CREDENTIAL_PROXY_URL
                        or GKE discovery seeded from $GOOGLE_CLOUD_PROJECT).
                        Also configurable via LOOKOUT_CLUSTERS_FROM, and
                        enabled automatically as auto when injected Google
                        auth or CREDENTIAL_PROXY_URL is active without
                        --kubeconfig/--context. With --google-client-id,
                        discovery runs as each caller, with their token,
                        cached five minutes: a caller sees only the clusters
                        they can read, and lookout needs no IAM; GKE clusters
                        only, so no kubeconfig fleet and only *.gke.goog
                        --clusters endpoints. Otherwise discovery runs lazily
                        on first use and every --rediscover, resolving
                        fully qualified GKE cluster paths on demand without a
                        restart. A name unique in the caller's set is used
                        bare; a repeated one is name@project (then
                        name@project/location); project/location/name,
                        projects/<p>/locations/<l>/clusters/<c>, and
                        gke_<p>_<l>_<c> always work. --store and --report
                        become stems:
                        each call reads its cluster's own file, named
                        the way a multi-cluster watch names it (not in
                        Google-token mode, where file names cannot be
                        proven unique). net probe, which measures from
                        lookout's own pod, is refused for every
                        cluster but the one lookout runs in. Serves
                        stateless HTTP, so replicas need no sticky
                        sessions.
  --google-auth=auto|adc|injected
                        how outbound Google Cloud and GKE control-plane DNS
                        calls authenticate outside Google-token mode: auto
                        (default: honors LOOKOUT_GOOGLE_AUTH,
                        CORE_AGENT_GOOGLE_AUTH, and MAST_GOOGLE_AUTH), adc
                        (Application Default Credentials), or injected
                        (static placeholder bearer token for an injecting
                        egress gateway, with zero GCE metadata lookups).
                        When CREDENTIAL_PROXY_URL (and optional
                        CREDENTIAL_PROXY_TOKEN_FILE) is set, Google discovery
                        and cluster API reads route through /v1/gcp/ and
                        /v1/k8s/<p>/<l>/<c> automatically.
  --rediscover=<dur>    how often the shared cluster set is refreshed
                        without Google-token mode (default 10m).
  --default-cluster=<name>
                        on a multi-cluster endpoint, the cluster a call
                        that names none reads, when the caller can read
                        it. Without it, such a call reads the caller's
                        only readable cluster in --default-project, or
                        their only readable cluster at all, and
                        otherwise is answered with candidates (or, for a
                        client that supports elicitation, the person is
                        asked). Discovery checks each cluster once per
                        caller: listing a cluster is not reading it.
  --default-project=<project>
                        the project preferred when a call names no
                        cluster, or a bare name that repeats across
                        projects; its clusters are listed first.
  --folder-discovery=auto|asset|resourcemanager
                        how folders/<id> and organizations/<id> scopes
                        are searched: Cloud Asset Inventory, falling
                        back to a Resource Manager walk (auto, the
                        default); Cloud Asset Inventory only; or never
                        Cloud Asset Inventory.
  --max-concurrency-per-cluster=<n>
                        cap each cluster's calls in flight, so one slow
                        API server cannot hold every slot; HTTP
                        endpoints turn away calls past it at once, while
                        stdio queues them until a slot opens or the call
                        is canceled. Default: the global limit (8)
                        divided by the number of clusters, at least 2.
  --exemptions=<path>   path to an exemption YAML file pinned for all
                        MCP tool invocations. k8s_audit_exemptions is
                        advertised only when this flag is set.
  --store=<path>        path to a sentinel SQLite store pinned for MCP
                        tool invocations that read historical state.
                        k8s_findings_diff is advertised only when this
                        flag is set.
  --report=<path>       path to a findings report pinned for MCP tool
                        invocations that read one.
  --profile=<name>      advertise only one curated tool surface
                        instead of all of them (see below).
  --tools=<selection>   adjust the surface tool by tool, left to
                        right: "all" adds every tool, a profile name
                        adds its members, a tool name adds one, and a
                        "-" prefix removes. Combines with --profile,
                        which is evaluated first — so
                        "--profile=triage --tools=-k8s_triage_logs"
                        is the triage surface minus the logs tool.
  --list-tools          print the tools this selection would
                        advertise, with the JSON schema bytes each
                        costs on every model call, and exit.
  --probe-from-image=<repo>@sha256:<digest>
                        serve k8s_net_probe_from (lookout net
                        probe-from), the one tool that CHANGES a
                        workload: it adds an ephemeral probe
                        container to a named pod, which stays in the
                        pod's spec. Never served without this flag;
                        --tools and profiles cannot add it. The value
                        fixes the image the probe container runs
                        (digest-pinned; tags refused), so the tool
                        takes no image argument. The identity also
                        needs the deploy-probe/ grant
                        (docs/in-pod-probe-design.md).
  --max-response-bytes=<n>
                        cap each tool result at n bytes (default
                        100000, about the 25k-token cap MCP clients
                        such as Claude Code apply; 0 disables). A
                        larger answer is cut at a finding-line
                        boundary, sorting worst-first by severity before
                        cutting (or keeping the newest entries, for a
                        timeline), and its summary line says so:
                        findings= is what was returned,
                        response_truncated=<n> and
                        response_truncated_severity= count what was
                        left out, and response_hint names the accepted
                        arguments that narrow the call (since only for
                        tools that read a time window).
                        k8s_list_clusters is cut the same way, keeping
                        the first clusters and pointing at filter.
  --access-log=<path>   append one logfmt line per tool call:
                        ts, tool, exit code, duration, response
                        bytes (plus remote peer address on HTTP,
                        truncated=<n> when a result was cut, and
                        elicit=cluster when a call pauses to ask the
                        client to pick a cluster). Created if absent,
                        appended if not, mode 0600. Deliberately not
                        the arguments or the response body — the log is
                        an operational record, not a second copy of
                        cluster data. Optional on loopback, mandatory
                        off-host.

Profiles:
%s
Every tool advertised is paid for on every model call, in tokens and
in the model's accuracy at choosing among near-identical options — the
full surface is well over a hundred kilobytes of JSON schema. Serve
the smallest surface that answers the questions the agent asks.

A profile also leaves out of its tools' schemas the parameters that
serve a different job: triage does not advertise k8s_scan include
(posture is the audit profile's job) or tuning knobs such as
k8s_triage_workload lists. A client that passes one is still served
as before. A parameter stays advertised if any selected profile the
tool belongs to shows it, and a tool reached through no selected
profile is shown in full.

With no flags the transport is stdio: JSON-RPC on stdin/stdout, the
transport a daemon uses when it spawns "lookout mcp" as a child
process. Diagnostics go to stderr only.
`

// splitList splits a comma-separated flag value, dropping blanks.
func splitList(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// enableProbeFrom swaps the CLI build of `net probe-from` (which
// takes --image) for one with the operator's image fixed and no
// image argument in its schema, and adds the tool to the selection.
// The image is the operator's decision, made where the server is
// configured; a model calling the tool cannot choose what runs in the
// pod (docs/in-pod-probe-design.md, "MCP exposure").
func enableProbeFrom(base *checks.Registry, selected map[string]bool, image string) (*checks.Registry, map[string]bool, error) {
	if err := netprobe.ValidImage(image); err != nil {
		return nil, nil, err
	}
	served := netprobe.NewFrom(netprobe.FromDeps{}, netprobe.FromConfig{Image: image})
	reg := checks.NewRegistry()
	for _, c := range base.All() {
		if c.Name == served.Name {
			c = served
		}
		reg.Register(c)
	}
	sel, err := mcpserver.EnablePrivileged(reg, selected, served.MCPName)
	if err != nil {
		return nil, nil, err
	}
	return reg, sel, nil
}

func runMCP(ctx context.Context, args []string) int {
	return mcpMain(ctx, args, os.Stdout, os.Stderr)
}

func validateMCPGoogleFlags(googleMode bool, googleAuth, authTokenFile, googleAllow, googleAllowWrite, googleGroupsSA, resourceURL string) string {
	if !googleMode {
		for _, f := range []struct {
			name string
			set  bool
		}{
			{"--google-allow", googleAllow != ""},
			{"--google-allow-write", googleAllowWrite != ""},
			{"--google-groups-service-account", googleGroupsSA != ""},
			{"--resource-url", resourceURL != ""},
		} {
			if f.set {
				return f.name + " only applies in Google-token mode; pass --google-client-id as well."
			}
		}
		return ""
	}
	if norm, _ := cloud.NormalizeGoogleAuth(googleAuth); norm == cloud.GoogleAuthInjected {
		return "--google-auth=injected and --google-client-id are exclusive: Google-token mode sends each caller's own Google token"
	}
	if cloud.HasCredentialProxy() {
		return "CREDENTIAL_PROXY_URL cannot be combined with --google-client-id: Google-token mode sends each caller's own Google token directly to *.gke.goog"
	}
	switch {
	case authTokenFile != "":
		return "--google-client-id and --auth-token-file are exclusive: pick one way to authenticate callers"
	case googleAllow == "":
		return "--google-client-id needs --google-allow: an empty allow-list would admit no one"
	case resourceURL == "":
		return "--google-client-id needs --resource-url, this server's MCP URL as clients reach it (e.g. https://lookout.example.com/mcp)"
	default:
		return ""
	}
}

func effectiveClustersFrom(ctx context.Context, googleMode bool, clustersFlag, clustersFrom, kubeconfig, contextName string) string {
	if clustersFlag != "" || clustersFrom != "" || kubeconfig != "" || contextName != "" {
		return clustersFrom
	}
	if envScopes := strings.TrimSpace(os.Getenv(fleet.ClustersFromEnv)); envScopes != "" {
		return envScopes
	}
	if !googleMode && (cloud.IsInjectedGoogleAuth(ctx) || cloud.HasCredentialProxy()) {
		return fleet.AutoScope
	}
	return ""
}

// mcpMain is runMCP with injectable streams for tests.
func mcpMain(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lookout mcp", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	listen := fs.String("listen", "", "loopback host:port for streamable HTTP; empty for stdio")
	profile := fs.String("profile", "", "advertise one curated tool surface instead of all of them")
	tools := fs.String("tools", "", "adjust the advertised tools: all,<profile>,<tool>,-<tool>, left to right")
	listTools := fs.Bool("list-tools", false, "print the selected tools and their schema cost, then exit")
	accessLog := fs.String("access-log", "", "append one line per tool call to this path")
	allowNonLoopback := fs.Bool("allow-non-loopback", false, "permit a routable --listen address (requires --auth-token-file and --access-log)")
	authTokenFile := fs.String("auth-token-file", "", "require this bearer token on every HTTP request")
	probeFromImage := fs.String("probe-from-image", "", "serve the privileged k8s_net_probe_from tool, running this digest-pinned image")
	kubeconfig := fs.String("kubeconfig", "", "path to a kubeconfig file pinned for all MCP tool calls")
	contextName := fs.String("context", "", "kubeconfig context pinned for all MCP tool calls")
	exemptions := fs.String("exemptions", "", "path to an exemption YAML file pinned for all MCP tool calls")
	store := fs.String("store", "", "path to a sentinel SQLite store pinned for MCP tool calls that read one")
	report := fs.String("report", "", "path to a findings report pinned for MCP tool calls that read one")
	googleClientID := fs.String("google-client-id", "", "Google-token mode: the OAuth client ID(s) callers' tokens must be issued to (comma-separated)")
	googleAllow := fs.String("google-allow", "", "Google-token mode: who is let in (comma-separated emails, @domain or group:<email>)")
	googleAllowWrite := fs.String("google-allow-write", "", "Google-token mode: who may call tools that change state (comma-separated emails, @domain or group:<email>)")
	googleGroupsSA := fs.String("google-groups-service-account", "", "Google-token mode: the service account group: entries are checked as (impersonated; it holds Groups Reader)")
	resourceURL := fs.String("resource-url", "", "Google-token mode: this server's MCP URL as clients reach it")
	clustersFlag := fs.String("clusters", "", "serve several clusters: comma-separated name=endpoint pairs")
	clustersFrom := fs.String("clusters-from", "", "serve several clusters, discovered from these scopes")
	rediscover := fs.Duration("rediscover", mcpserver.DefaultRediscover, "how often the shared cluster set is refreshed")
	maxPerCluster := fs.Int("max-concurrency-per-cluster", 0, "cap each cluster's calls in flight on a multi-cluster endpoint")
	maxResponseBytes := fs.Int("max-response-bytes", mcpserver.DefaultMaxResponseBytes, "cap each tool result at this many bytes, cut at a finding-line boundary; 0 disables")
	defaultCluster := fs.String("default-cluster", "", "the cluster a call that names none reads, when the caller can read it")
	defaultProject := fs.String("default-project", "", "the project preferred when a call names no cluster or a repeated name")
	folderDiscovery := fs.String("folder-discovery", "", "how folder and organization scopes are searched: auto, asset or resourcemanager")
	googleAuth := fs.String("google-auth", "", "how Google Cloud and GKE DNS calls authenticate: auto, adc, or injected")
	wf := registerWorkloadFlags(fs)
	of := registerOAuthFlags(fs)
	reg := checks.Default()
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			fmt.Fprintf(stdout, mcpHelp, mcpserver.ProfileHelp(reg))
			return 0
		}
		fmt.Fprintf(stderr, "lookout mcp: %v\nRun 'lookout mcp --help' for usage.\n", err)
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "lookout mcp: unexpected argument %q\nRun 'lookout mcp --help' for usage.\n", fs.Arg(0))
		return 2
	}
	if err := cloud.ValidateGoogleAuth(*googleAuth); err != nil {
		fmt.Fprintf(stderr, "lookout mcp: %v\nRun 'lookout mcp --help' for usage.\n", err)
		return 2
	}
	if *googleAuth != "" {
		ctx = cloud.WithGoogleAuth(ctx, *googleAuth)
	}
	if _, err := cloud.CredentialProxyFromEnv(); err != nil {
		fmt.Fprintf(stderr, "lookout mcp: %v\nRun 'lookout mcp --help' for usage.\n", err)
		return 2
	}
	// The HTTP-only flags are rejected on stdio rather than ignored: a
	// token that authenticates nothing reads, to whoever wrote the
	// config, exactly like a token that does.
	googleMode := *googleClientID != ""
	if problem := validateMCPGoogleFlags(googleMode, *googleAuth, *authTokenFile, *googleAllow, *googleAllowWrite, *googleGroupsSA, *resourceURL); problem != "" {
		fmt.Fprintf(stderr, "lookout mcp: %s\nRun 'lookout mcp --help' for usage.\n", problem)
		return 2
	}
	if problem := of.problem(googleMode); problem != "" {
		fmt.Fprintf(stderr, "lookout mcp: %s\n", problem)
		return 2
	}
	if problem := wf.problem(*listen, *allowNonLoopback, *accessLog, of.enabled()); problem != "" {
		fmt.Fprintf(stderr, "lookout mcp: %s\n", problem)
		return 2
	}
	if *listen == "" {
		for _, f := range []struct {
			name string
			set  bool
		}{
			{"--auth-token-file", *authTokenFile != ""},
			{"--allow-non-loopback", *allowNonLoopback && *wf.listen == ""},
			{"--google-client-id", googleMode},
		} {
			if f.set {
				fmt.Fprintf(stderr, "lookout mcp: %s has no effect on the stdio transport "+
					"(there is no HTTP request to authenticate); pass --listen=<host:port> as well.\n"+
					"Run 'lookout mcp --help' for usage.\n", f.name)
				return 2
			}
		}
	} else if err := (mcpserver.BindPolicy{
		Listen:           *listen,
		AllowNonLoopback: *allowNonLoopback,
		HasAuthToken:     *authTokenFile != "" || googleMode,
		HasAccessLog:     *accessLog != "",
	}).Validate(); err != nil {
		fmt.Fprintf(stderr, "lookout mcp: %v\n", err)
		return 2
	}
	clustersFromVal := effectiveClustersFrom(ctx, googleMode, *clustersFlag, *clustersFrom, *kubeconfig, *contextName)
	multiCluster := *clustersFlag != "" || clustersFromVal != ""
	if !multiCluster {
		for _, f := range []struct {
			name string
			set  bool
		}{
			{"--default-cluster", *defaultCluster != ""},
			{"--default-project", *defaultProject != ""},
			{"--folder-discovery", *folderDiscovery != ""},
		} {
			if f.set {
				fmt.Fprintf(stderr, "lookout mcp: %s only applies to a multi-cluster endpoint; pass --clusters or --clusters-from as well\nRun 'lookout mcp --help' for usage.\n", f.name)
				return 2
			}
		}
	}
	if err := fleet.ValidFolderSearch(*folderDiscovery); err != nil {
		fmt.Fprintf(stderr, "lookout mcp: %v\nRun 'lookout mcp --help' for usage.\n", err)
		return 2
	}
	if !multiCluster && *maxPerCluster != 0 {
		fmt.Fprintf(stderr, "lookout mcp: --max-concurrency-per-cluster only applies to a multi-cluster endpoint; pass --clusters or --clusters-from as well\nRun 'lookout mcp --help' for usage.\n")
		return 2
	}
	if *maxPerCluster < 0 {
		fmt.Fprintf(stderr, "lookout mcp: --max-concurrency-per-cluster must not be negative\nRun 'lookout mcp --help' for usage.\n")
		return 2
	}
	if *maxResponseBytes < 0 {
		fmt.Fprintf(stderr, "lookout mcp: --max-response-bytes must not be negative (0 disables the cap)\nRun 'lookout mcp --help' for usage.\n")
		return 2
	}
	if problem := multiClusterProblem(multiCluster, googleMode, *clustersFlag, clustersFromVal, *kubeconfig, *contextName, *store, *report, *rediscover, fs); problem != "" {
		fmt.Fprintf(stderr, "lookout mcp: %s\nRun 'lookout mcp --help' for usage.\n", problem)
		return 2
	}
	serverFlags := mcpserver.ServerFlags{
		Exemptions: *exemptions,
		Store:      *store,
	}
	selected, err := mcpserver.ResolveToolsFor(reg, *profile, *tools, serverFlags)
	if err != nil {
		fmt.Fprintf(stderr, "lookout mcp: %v\nRun 'lookout mcp --help' for usage.\n", err)
		return 2
	}
	if *probeFromImage != "" {
		reg, selected, err = enableProbeFrom(reg, selected, *probeFromImage)
		if err != nil {
			fmt.Fprintf(stderr, "lookout mcp: --probe-from-image: %v\n", err)
			return 2
		}
	}
	if *listTools {
		fmt.Fprint(stdout, mcpserver.ToolListingFor(reg, selected, serverFlags, multiCluster, mcpserver.ResolveViews(*profile, *tools)))
		return 0
	}

	var log *mcpserver.AccessLog
	if *accessLog != "" {
		l, closer, err := mcpserver.OpenAccessLog(*accessLog)
		if err != nil {
			// A log that cannot be opened is a usage error, not a
			// degraded mode: an operator who asked to be able to
			// answer "what did the agent call" must not find out
			// afterwards that nothing was recorded.
			fmt.Fprintf(stderr, "lookout mcp: %v\n", err)
			return 2
		}
		defer func() { _ = closer.Close() }()
		log = l
	}

	var auth *mcpserver.BearerAuth
	if *authTokenFile != "" {
		a, err := mcpserver.LoadAuthToken(*authTokenFile)
		if err != nil {
			fmt.Fprintf(stderr, "lookout mcp: %v\n", err)
			return 2
		}
		auth = a
	}

	var google *mcpserver.GoogleAuth
	if googleMode {
		logger := slog.New(slog.NewTextHandler(stderr, nil))
		pathB, err := of.build(ctx, logger)
		if err != nil {
			fmt.Fprintf(stderr, "lookout mcp: %v\n", err)
			return 2
		}
		if pathB != nil && hasClientCredentials(pathB.Clients) && *wf.rules == "" {
			fmt.Fprintf(stderr, "lookout mcp: --oauth-clients-file has client-credentials clients (workloads), and without --workload-rules they may call nothing; "+
				"grant each one tools with a rule naming identities: [client:<client_id>]%s\n", usageHint)
			return 2
		}
		g, err := mcpserver.NewGoogleAuth(mcpserver.GoogleOptions{
			AuthServer: pathB,
			ClientIDs:  splitList(*googleClientID),
			Allow:      splitList(*googleAllow),
			AllowWrite: splitList(*googleAllowWrite),
			Resource:   *resourceURL,
			Logger:     logger,

			GroupsServiceAccount: *googleGroupsSA,
		})
		if err != nil {
			fmt.Fprintf(stderr, "lookout mcp: %v\n", err)
			return 2
		}
		google = g
	}

	workloads, code := wf.build(reg, multiCluster, stderr)
	if code != 0 {
		return code
	}
	defer func() { _ = workloads.Close() }()

	var (
		clusters *mcpserver.Clusters
		localFn  func(context.Context) string
	)
	if multiCluster {
		effDefaultProject := *defaultProject
		if effDefaultProject == "" && clustersFromVal == fleet.AutoScope {
			effDefaultProject = fleet.DefaultAutoProject()
		}
		c, code := startClusters(ctx, fleet.Spec{Clusters: *clustersFlag, ClustersFrom: clustersFromVal, FolderSearch: *folderDiscovery},
			googleMode, *rediscover, *defaultCluster, effDefaultProject, stderr)
		if c == nil {
			return code
		}
		clusters = c
		localFn = localClusterName
	}

	server := mcpserver.New(reg, version.Semver(),
		mcpserver.WithClusters(clusters),
		mcpserver.WithLocalClusterFunc(localFn),
		mcpserver.WithMaxConcurrencyPerCluster(*maxPerCluster),
		mcpserver.WithQueuePerCluster(*listen == "" && *wf.listen == ""),
		mcpserver.WithMaxResponseBytes(*maxResponseBytes),
		mcpserver.WithTools(selected),
		mcpserver.WithViews(mcpserver.ResolveViews(*profile, *tools)),
		mcpserver.WithAccessLog(log),
		mcpserver.WithSelection(*kubeconfig, *contextName),
		mcpserver.WithGoogleAuthMode(*googleAuth),
		mcpserver.WithExemptions(*exemptions),
		mcpserver.WithStore(*store),
		mcpserver.WithReport(*report),
		mcpserver.WithGoogleAuth(google),
		mcpserver.WithWorkloadAuth(workloads),
	)
	if err := mcpserver.Serve(ctx, server, mcpserver.ServeOptions{
		Listen:           *listen,
		AllowNonLoopback: *allowNonLoopback,
		Auth:             auth,
		Google:           google,
		Announce:         stderr,
		AccessLogPath:    *accessLog,
		Stateless:        multiCluster,
		MTLSListen:       *wf.listen,
		Workloads:        workloads,
	}); err != nil {
		fmt.Fprintf(stderr, "lookout mcp: %v\n", err)
		return 1
	}
	return 0
}
