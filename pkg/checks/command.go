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

// Package checks is the read-path command surface: implementations
// plus the metadata registry that is the single source of truth for
// every invocation surface (§4.3, §4.4.3). One Command declaration
// generates the CLI --help text, will generate the MCP JSON schema
// (mcp change), and stubs the skill reference docs — the §13
// contract tests keep emitted output and declared metadata from
// drifting apart.
package checks

import (
	"context"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// Command is one read-path command's metadata + implementation.
type Command struct {
	// Name is the CLI name under the multicall binary: either
	// "<group> <sub>" (e.g. "triage logs") or a bare top-level
	// name (e.g. "bundle").
	Name string
	// MCPName is the 1:1 MCP tool name (§4.3), e.g.
	// "k8s_triage_workload".
	MCPName string
	// Summary is the one-line when-to-use description, written as
	// a micro-skill (§4.4.1): when to reach for this, anchored to
	// a concept the model already knows — not a restatement of
	// the name.
	Summary string
	// Positional declares the command's positional argument, if it
	// takes one (at most one; multi-positional surfaces are not
	// part of the design). Content validation is the command's own
	// job — return emit.UsageErrorf for exit 2.
	Positional *Positional
	// Flags declares the command-specific flags. The §4.2 common
	// flags are implicit on every command and must not be
	// redeclared.
	Flags []emit.FlagSpec
	// Kinds is the ledger of finding kinds this command may emit
	// (issue #278). Contract tests fail a command that emits an
	// undeclared kind, or one at a severity it did not declare.
	Kinds []KindField
	// Output is the glossary of Details keys this command may
	// emit. The envelope fields (emit.EnvelopeFields) are
	// implicit. Contract tests fail a command that emits an
	// undeclared key.
	Output []OutputField
	// MCPProfiles names the curated MCP tool profiles this command
	// belongs to (issue #280), e.g. "triage". A profile is a subset
	// of the tool surface an agent can ask for
	// (`lookout mcp --profile=triage`) so it does not pay for — and
	// choose among — every tool on every turn.
	//
	// Membership is declared here, with the command, for the same
	// reason its flags and output glossary are: a second registry
	// listing tool names by profile would be a list to forget to
	// update. Empty means the command is advertised only by the
	// default full surface, which every command is always part of.
	MCPProfiles []string
	// MCPProfileViews narrows how the command is presented under one
	// of the profiles it belongs to (#884), keyed by profile name. A
	// profile is a claim about what an agent is doing, and some of a
	// tool's parameters belong to a different job: `scan --include`
	// pulls posture into an incident, and tuning knobs like `bundle
	// --lists` are guessed at rather than understood. The view leaves
	// those out of the tool's advertised schema on that profile only;
	// the full surface and the CLI keep everything.
	//
	// Hidden is not removed: a client that passes a hidden parameter
	// is served exactly as before, validated as before (the MCP
	// surface follows docs/cli-stability-policy.md, and a parameter
	// that was advertised in a release is Stable). That is the
	// difference from InapplicableCommonFlags, which the command
	// rejects outright.
	MCPProfileViews map[string]MCPProfileView
	// Examples are complete invocations for the --help text, one
	// per line, without shell decoration.
	Examples []string
	// Run is the implementation, executed under emit.Run.
	Run emit.CheckFunc
	// GraphBacked marks commands that answer from the topology graph
	// and therefore accept the §6.6 point-in-time flags (--at,
	// --store) in addition to the §4.2 common set. Live-only
	// commands reject --at as an unknown flag.
	GraphBacked bool
	// CallerFiltered marks commands whose findings ARE rows lookout reads
	// as itself (the sentinel store, a report file), not live reads. When
	// an invocation runs as its caller (#699), each such finding is shown
	// only if the caller may see its namespace (emit.Visibility).
	// GraphBacked commands are always filtered (--at reads history from
	// the store); live-read commands never are, because the API server
	// already applied the caller's RBAC to everything they read.
	CallerFiltered bool
	// Hidden commands resolve and run but are omitted from every
	// listing (used for test scaffolding).
	Hidden bool
	// TimeoutDefault overrides the shared --timeout default
	// (emit.DefaultTimeout) for this command. Zero — every command
	// but `scan` — keeps the shared value. A composition that runs a
	// dozen checks under one invocation cannot live inside the
	// single-check budget; declaring the larger default here means
	// --help, the MCP schema, and the reference page all show the
	// number that is actually in force.
	TimeoutDefault time.Duration
	// Writes marks a command that MUTATES state rather than only
	// reading it (e.g. `triage status --status=...`, the §9.4
	// triage-status upsert). The MCP surface advertises such a tool
	// with ReadOnlyHint:false so a convention-following client does
	// not auto-approve it as a read (issue #105). Plain additive
	// field: the zero value (false) keeps every existing read-path
	// command exactly as it was.
	Writes bool
	// Privileged marks a command that changes a workload in the
	// cluster and is opt-in end to end (DESIGN §5, amendment of
	// 2026-10-07; docs/in-pod-probe-design.md). Such a command runs
	// from the CLI like any other, but the MCP server never
	// advertises it by default: neither the full surface,
	// `--tools=all` nor any profile includes it, and only an operator
	// flag on `lookout mcp` adds it. No composition (`scan`, `health`,
	// `bundle`, the sentinel) runs one. A privileged command must
	// also declare Writes.
	Privileged bool
	// Local marks a command whose answer is measured from where lookout
	// runs, not read from the cluster: `net probe` sends its packets from
	// lookout's own pod. On a multi-cluster endpoint (#700) it is refused
	// for every cluster but the one lookout runs in, because a probe from
	// here says nothing about another cluster's network, and an agent
	// reads a clean result as evidence against a fault there.
	Local bool
	// NewestLast marks a command whose findings are a timeline, oldest
	// first and newest last (`triage events`, `triage changes`), rather
	// than the usual most-important-first order. When `lookout mcp`
	// cuts an answer to --max-response-bytes it keeps the head of the
	// stream, which for most commands is the worst of it; for a
	// NewestLast command the head is the oldest, least relevant part,
	// so it keeps the tail instead. Output on every other surface is
	// unaffected. Plain additive field: the zero value keeps the head.
	NewestLast bool
	// UsesSince marks a command that honours --since: its answer reads
	// inv.Scope.Since, directly or by handing it to a part it runs
	// (`bundle` passes it to its events and logs sections). Every
	// command accepts the flag, but most ignore it, so when `lookout
	// mcp` cuts an answer to --max-response-bytes its hint offers since
	// as a way to narrow the call only for a command that declares
	// this (#756). pkg/checks/all's TestUsesSinceMatchesTheSource holds
	// the declaration to the code. Plain additive field: the zero value
	// is "ignores --since".
	UsesSince bool
	// InapplicableCommonFlags lists §4.2 common scope flag names
	// ("namespace", "A", "workload", "since") that this command rejects
	// as usage errors. CLI flag parsing keeps the uniform §4.2 flag set
	// (still rejecting them with each command's explanatory exit-2
	// message), while the MCP surface omits them from the tool's
	// inputSchema, rejects them as unknown arguments in argv, and never
	// suggests them in response_hint narrowing hints (#867). Plain
	// additive field: empty means all common scope flags stay in the
	// MCP schema.
	InapplicableCommonFlags []string
	// MCPDefaultAllNamespaces causes the MCP surface to default
	// all_namespaces to true when the caller passes none of namespace,
	// all_namespaces, or workload (DESIGN.md §4.3 amendment, #867). CLI
	// invocations are unaffected and keep requiring an explicit scope.
	MCPDefaultAllNamespaces bool
	// MCPRequiresServerFlag names the operator-pinned server path flag
	// ("exemptions" or "store") that `lookout mcp` must be configured
	// with for this tool to be usable over MCP. Because server-scoped
	// path flags are stripped from MCP input schemas, advertising such
	// a tool without the flag guarantees a usage error on every call;
	// `lookout mcp` omits it from the advertised surface when the
	// required flag is unset (#867). Empty means no server flag is
	// required.
	MCPRequiresServerFlag string
}

// MCPProfileView is one profile's presentation of a command on the
// MCP surface (Command.MCPProfileViews, #884).
type MCPProfileView struct {
	// Hide names command-specific flags (CLI spelling, e.g.
	// "cert-warn") the profile leaves out of the tool's inputSchema.
	// They stay accepted when passed.
	Hide []string
	// Summary, when set, replaces Summary in the tool description on
	// this profile — for a summary that advertises a hidden flag,
	// which would otherwise teach the model the parameter the schema
	// no longer offers.
	Summary string
}

// MCPView returns the command's presentation under profile: the zero
// view (everything advertised, the declared Summary) for the full
// surface and for any profile that declares none.
func (c Command) MCPView(profile string) MCPProfileView {
	return c.MCPProfileViews[profile]
}

// MCPHides reports whether flag is left out of the advertised schema
// under profile.
func (c Command) MCPHides(profile, flag string) bool {
	return slices.Contains(c.MCPView(profile).Hide, flag)
}

// OutputField documents one Details key a command may emit.
type OutputField struct {
	Name string
	Doc  string
}

// KindField documents one finding kind a command may emit.
//
// The kind is the most load-bearing string lookout writes. `findings
// diff` keys transitions on it, an operator writes an exemption
// against it, the sentinel routes on the signal it converts to, and a
// downstream consumer switches on it — so it is a public contract
// whether or not anything declares it. Before this ledger nothing
// did: a typo was a silent new kind, a rename broke every consumer
// with nothing failing in CI, and a new contributor could learn the
// vocabulary only by grep.
//
// Declaring kinds with the command is the same pattern Output already
// uses, applied to a second field: one declaration, validated at
// registration, enforced against emitted output by the §13 contract
// tests, and rendered into every documentation surface.
type KindField struct {
	// Name is the kind, "<owner>.<slug>" in lowercase snake_case
	// (e.g. "pod.crashloop"). The owner prefix names the family of
	// claims, not the command: `triage delta` and `health` both emit
	// pod.* on purpose, because a crashloop is a crashloop whichever
	// command found it.
	Name string
	// Doc is the one-line claim — what is true of the subject when
	// this kind appears. Written for a reader deciding whether to
	// act, not as a restatement of the name.
	Doc string
	// Severity is every severity this kind is emitted at, worst
	// first. Most kinds have exactly one; a kind whose level depends
	// on a threshold ("expiring" vs "expired", a saturation band)
	// declares each, and emitting one it did not declare fails the
	// contract test. Declaring the set rather than a single worst
	// value is what lets an operator tell "this can page you" from
	// "this is always informational".
	Severity []string
}

// Kind builds a KindField. It exists because the severity list reads
// far better variadic than as a slice literal, and a ledger is read
// far more often than it is written:
//
//	checks.Kind("edge.cert_expiring", "a TLS certificate expires inside the --cert-warn window", emit.SeverityWarning)
func Kind(name, doc string, severity ...string) KindField {
	return KindField{Name: name, Doc: doc, Severity: severity}
}

// CloudUnavailableKind is the ledger entry for the §2 degradation
// record every cloud-backed command emits when the provider
// capability it needs is not there. It lives here, rather than beside
// an emitter, because there is no single emitter: five packages
// hand-roll the same finding. One declaration keeps them saying the
// same thing.
func CloudUnavailableKind() KindField {
	return Kind("cloud.unavailable",
		"the cloud capability this check needs is unavailable, so nothing was examined — an explicit degradation record, never silence (§2, §11)",
		emit.SeverityInfo)
}

// Positional documents a command's positional argument for the
// usage line, --help, and (later) the MCP schema.
type Positional struct {
	// Meta is the placeholder shown in the usage line, e.g.
	// "<Kind>/[<namespace>/]<name>".
	Meta string
	// Doc explains the argument's syntax and defaults, --help
	// style: terse, exhaustive, written for an agent reader.
	Doc string
}

// AcceptsCommonFlag reports whether common flag name (e.g. "namespace",
// "A", "workload", "since") applies to this command on the MCP surface.
func (c Command) AcceptsCommonFlag(name string) bool {
	for _, f := range c.InapplicableCommonFlags {
		if f == name {
			return false
		}
	}
	return true
}

// CommonFlags returns the §4.2 common flags as this command accepts
// them — emit.CommonFlags with the --timeout default replaced when
// the command declares its own. Every surface that renders the common
// flag table (--help, the skill and site reference pages, the MCP
// input schema) goes through here so none of them can advertise a
// default the runner will not use.
func (c Command) CommonFlags() []emit.FlagSpec {
	return emit.CommonFlagsWith(c.TimeoutDefault)
}

// DefaultFlags returns the FlagValues this command sees when invoked
// with no flags: its own specs plus the common (and, when graph-
// backed, the §6.6 history) flags, each at its declared default. It
// is how a composition builds the child emit.Invocation it hands to
// Run — see emit.DefaultFlags.
func (c Command) DefaultFlags(overrides ...emit.Field) (emit.FlagValues, error) {
	specs := c.CommonFlags()
	if c.GraphBacked {
		specs = append(specs, emit.GraphHistoryFlags()...)
	}
	return emit.DefaultFlags(append(specs, c.Flags...), overrides...)
}

// Group returns the command's group ("" for top-level commands).
func (c Command) Group() string {
	if i := strings.IndexByte(c.Name, ' '); i >= 0 {
		return c.Name[:i]
	}
	return ""
}

// Sub returns the subcommand token within the group (the full name
// for top-level commands).
func (c Command) Sub() string {
	if i := strings.IndexByte(c.Name, ' '); i >= 0 {
		return c.Name[i+1:]
	}
	return c.Name
}

// groupDocs are the §4.1 command groups with their listing
// summaries. Registering a command under an unknown group is an
// error: new groups are a design-doc change first.
var groupDocs = map[string]string{
	"audit":    "best-practice posture: the absence of a safety net around a workload or cluster that is currently healthy — a different claim from the incident groups, which is why it is a different group",
	"triage":   "incident reads: everything abnormal, condensed logs/events, blast radius, what changed",
	"findings": "run-to-run finding state: diff two scans into transitions (new/ongoing/escalated/resolved), ack a subject for a window",
	"state":    "dependency + configuration verification: edges, webhooks, workload identity, volumes",
	"stab":     "stability reads: GitOps drift, node-drain blockers",
	"perf":     "control-plane and startup performance via Cloud Monitoring query packs",
	"cloud":    "GCP-side reads: stockouts, orphaned resources, IP space, quota",
	"net":      "active DNS/TCP/HTTP probes from inside the cluster",
}

// GroupSummary returns the listing summary for a §4.1 group.
func GroupSummary(group string) string { return groupDocs[group] }

// mcpProfileDocs are the curated MCP tool profiles (issue #280) with
// the one-line description `lookout mcp --help` prints. Declaring a
// command into a profile that is not here is a registration error:
// a profile is a claim that some set of tools is a coherent working
// surface, which is a judgment call, not a string.
//
// Profiles are deliberately few and deliberately overlapping. They
// are not a taxonomy of the command set — the §4.1 groups already
// are one — they are answers to "what does this agent need loaded".
var mcpProfileDocs = map[string]string{
	"triage": "an agent working an incident: the zero-argument entry point, the workload bundle, what is broken, what changed, the logs, live CPU and memory usage against limits, the run-to-run diff, and one object's spec as the fallback for what the bundle does not join",
	"audit":  "an agent reviewing posture rather than chasing an outage: the audit group plus the scan that can run it",
}

// ProfileFull is the default profile: every advertisable command.
// It is not declarable on a Command — membership is automatic — and
// it is reserved so a profile can never be named the same as the
// escape hatch that turns profiles off.
const ProfileFull = "full"

// MCPProfileNames returns the declared profile names, sorted, NOT
// including ProfileFull.
func MCPProfileNames() []string {
	out := make([]string, 0, len(mcpProfileDocs))
	for name := range mcpProfileDocs {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// MCPProfileSummary returns the one-line description of a profile,
// or "" if it is not a declared one.
func MCPProfileSummary(name string) string { return mcpProfileDocs[name] }

// MCPProfileNote renders the command's profile membership as a
// parenthetical for the generated reference pages, or "" when it is
// only in the default surface. It lives here so the skill docs and
// the site docs cannot phrase it two ways.
func (c Command) MCPProfileNote() string {
	if c.Privileged {
		return " (privileged: never on the default MCP surface or in any profile; the operator enables it with its own `lookout mcp` flag, see `lookout mcp --help`)"
	}
	if len(c.MCPProfiles) == 0 {
		return ""
	}
	quoted := make([]string, len(c.MCPProfiles))
	for i, p := range c.MCPProfiles {
		quoted[i] = "`" + p + "`"
	}
	return " (MCP profile: " + strings.Join(quoted, ", ") + ")"
}

// InMCPProfile reports whether the command is advertised under
// profile. ProfileFull matches every command, which is what makes it
// the default.
func (c Command) InMCPProfile(profile string) bool {
	if c.Privileged {
		return false
	}
	if profile == ProfileFull {
		return true
	}
	for _, p := range c.MCPProfiles {
		if p == profile {
			return true
		}
	}
	return false
}

var (
	namePattern     = regexp.MustCompile(`^[a-z][a-z0-9-]*( [a-z][a-z0-9-]*)?$`)
	mcpNamePattern  = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	outKeyPattern   = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	kindNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$`)
)

// validateKinds checks the finding-kind ledger: a well-formed
// <owner>.<slug> name, a real one-line claim, and a non-empty
// worst-first severity set drawn from the three levels.
func (c Command) validateKinds() error {
	if len(c.Kinds) == 0 {
		return fmt.Errorf("command %q: no Kinds declared — every command must name the finding kinds it emits (issue #278); "+
			"add checks.Kind(<kind>, <one-line claim>, <severities…>) for each", c.Name)
	}
	seen := map[string]bool{}
	for _, k := range c.Kinds {
		if !kindNamePattern.MatchString(k.Name) {
			return fmt.Errorf("command %q: finding kind %q must be <owner>.<slug> in lowercase snake_case", c.Name, k.Name)
		}
		if seen[k.Name] {
			return fmt.Errorf("command %q: finding kind %q declared twice", c.Name, k.Name)
		}
		seen[k.Name] = true
		if k.Doc == "" || strings.ContainsRune(k.Doc, '\n') {
			return fmt.Errorf("command %q: finding kind %q must have a one-line doc", c.Name, k.Name)
		}
		if len(k.Severity) == 0 {
			return fmt.Errorf("command %q: finding kind %q declares no severity", c.Name, k.Name)
		}
		for i, s := range k.Severity {
			if !emit.ValidSeverity(s) {
				return fmt.Errorf("command %q: finding kind %q declares severity %q, which is not one of %s",
					c.Name, k.Name, s, strings.Join(emit.Severities(), "/"))
			}
			if i > 0 && emit.SeverityRank(k.Severity[i-1]) >= emit.SeverityRank(s) {
				return fmt.Errorf("command %q: finding kind %q lists severities %s — they must be worst first and distinct",
					c.Name, k.Name, strings.Join(k.Severity, ","))
			}
		}
	}
	return nil
}

// validateProfiles checks the MCP profile memberships: each names a
// profile that exists, none is repeated, and none claims the reserved
// default.
func (c Command) validateProfiles() error {
	seen := map[string]bool{}
	for _, p := range c.MCPProfiles {
		if p == ProfileFull {
			return fmt.Errorf("command %q: MCP profile %q is implicit — every command is in the full surface, so declaring it says nothing", c.Name, p)
		}
		if _, ok := mcpProfileDocs[p]; !ok {
			return fmt.Errorf("command %q: unknown MCP profile %q (want one of %s) — a profile is a claim that some set of tools is a coherent working surface, so adding one means adding it to mcpProfileDocs with a description first",
				c.Name, p, strings.Join(MCPProfileNames(), ", "))
		}
		if seen[p] {
			return fmt.Errorf("command %q: MCP profile %q declared twice", c.Name, p)
		}
		seen[p] = true
	}
	if c.Hidden && len(c.MCPProfiles) > 0 {
		return fmt.Errorf("command %q: hidden commands are not advertised at all, so profile membership is meaningless", c.Name)
	}
	return c.validateProfileViews()
}

// validateProfileViews checks MCPProfileViews (#884): each view is for
// a profile the command is in (a view for a profile that never
// advertises the tool would be dead metadata), hides only the
// command's own flags, each once, and carries a one-line Summary if
// any.
func (c Command) validateProfileViews() error {
	for _, p := range slices.Sorted(maps.Keys(c.MCPProfileViews)) {
		v := c.MCPProfileViews[p]
		if !slices.Contains(c.MCPProfiles, p) {
			return fmt.Errorf("command %q: MCPProfileViews[%q] is for a profile the command is not in (MCPProfiles: %s)", c.Name, p, strings.Join(c.MCPProfiles, ", "))
		}
		if len(v.Hide) == 0 && v.Summary == "" {
			return fmt.Errorf("command %q: MCPProfileViews[%q] changes nothing", c.Name, p)
		}
		if strings.ContainsRune(v.Summary, '\n') {
			return fmt.Errorf("command %q: MCPProfileViews[%q].Summary must be one line", c.Name, p)
		}
		seen := map[string]bool{}
		for _, name := range v.Hide {
			if !slices.ContainsFunc(c.Flags, func(s emit.FlagSpec) bool { return s.Name == name }) {
				return fmt.Errorf("command %q: MCPProfileViews[%q] hides %q, which is not one of the command's own flags", c.Name, p, name)
			}
			if seen[name] {
				return fmt.Errorf("command %q: MCPProfileViews[%q] hides %q twice", c.Name, p, name)
			}
			seen[name] = true
		}
	}
	return nil
}

// validateMCPMetadata validates InapplicableCommonFlags,
// MCPDefaultAllNamespaces, and MCPRequiresServerFlag (#867).
func (c Command) validateMCPMetadata() error {
	seen := map[string]bool{}
	for _, f := range c.InapplicableCommonFlags {
		switch f {
		case "namespace", "A", "workload", "since":
		default:
			return fmt.Errorf("command %q: InapplicableCommonFlags contains %q (want namespace, A, workload, or since)", c.Name, f)
		}
		if seen[f] {
			return fmt.Errorf("command %q: InapplicableCommonFlags lists %q twice", c.Name, f)
		}
		seen[f] = true
	}
	if c.UsesSince && seen["since"] {
		return fmt.Errorf("command %q: declares both UsesSince and InapplicableCommonFlags[\"since\"]", c.Name)
	}
	if c.MCPDefaultAllNamespaces && seen["A"] {
		return fmt.Errorf("command %q: declares both MCPDefaultAllNamespaces and InapplicableCommonFlags[\"A\"]", c.Name)
	}
	switch c.MCPRequiresServerFlag {
	case "", "exemptions", "store":
	default:
		return fmt.Errorf("command %q: unknown MCPRequiresServerFlag %q (want empty, exemptions, or store)", c.Name, c.MCPRequiresServerFlag)
	}
	return nil
}

// EmitsKind reports whether the command declared kind, and at what
// severities. Consumers of the ledger (the contract tests, the
// generated glossary) go through here rather than scanning Kinds.
func (c Command) EmitsKind(kind string) (KindField, bool) {
	for _, k := range c.Kinds {
		if k.Name == kind {
			return k, true
		}
	}
	return KindField{}, false
}

// Validate checks a Command declaration for the mistakes that would
// otherwise surface at an operator's terminal: malformed names,
// unknown groups, flag specs that shadow §4.2 common flags or carry
// unparseable defaults, and glossary keys outside the envelope's key
// charset. Register calls this and panics on error (registration is
// init-time; a bad declaration is a compile-adjacent bug).
func (c Command) Validate() error {
	if !namePattern.MatchString(c.Name) {
		return fmt.Errorf("command name %q must be '<group> <sub>' or a bare lowercase name", c.Name)
	}
	if g := c.Group(); g != "" {
		if _, ok := groupDocs[g]; !ok {
			return fmt.Errorf("command %q: unknown group %q (add it to §4.1 and groupDocs first)", c.Name, g)
		}
	}
	if !mcpNamePattern.MatchString(c.MCPName) {
		return fmt.Errorf("command %q: MCP tool name %q must be lowercase snake_case", c.Name, c.MCPName)
	}
	if c.Summary == "" || strings.ContainsRune(c.Summary, '\n') {
		return fmt.Errorf("command %q: summary must be one non-empty line", c.Name)
	}
	if c.Run == nil {
		return fmt.Errorf("command %q: nil Run", c.Name)
	}
	if p := c.Positional; p != nil {
		if p.Meta == "" || strings.ContainsAny(p.Meta, " \n") {
			return fmt.Errorf("command %q: positional meta must be one non-empty token, got %q", c.Name, p.Meta)
		}
		if p.Doc == "" || strings.ContainsRune(p.Doc, '\n') {
			return fmt.Errorf("command %q: positional doc must be one non-empty line", c.Name)
		}
	}
	if c.TimeoutDefault < 0 {
		return fmt.Errorf("command %q: negative TimeoutDefault %s", c.Name, c.TimeoutDefault)
	}
	if c.Privileged && !c.Writes {
		return fmt.Errorf("command %q: Privileged without Writes — a command that changes a workload must be advertised as a write wherever it is served", c.Name)
	}
	if c.Privileged && len(c.MCPProfiles) > 0 {
		return fmt.Errorf("command %q: a Privileged command cannot join an MCP profile — profiles are client-selectable, and privileged tools are served only when the operator enables them", c.Name)
	}
	validateSpecs := emit.ValidateSpecs
	if c.GraphBacked {
		// Graph-backed commands also reserve the §6.6 --at/--store
		// flag names.
		validateSpecs = emit.ValidateGraphBackedSpecs
	}
	if err := validateSpecs(c.Flags); err != nil {
		return fmt.Errorf("command %q: %w", c.Name, err)
	}
	if err := c.validateKinds(); err != nil {
		return err
	}
	if err := c.validateProfiles(); err != nil {
		return err
	}
	if err := c.validateMCPMetadata(); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, e := range emit.EnvelopeFields() {
		seen[e] = true
	}
	for _, n := range emit.SummaryNoteFields() {
		seen[n] = true
	}
	for _, f := range c.Output {
		if !outKeyPattern.MatchString(f.Name) {
			return fmt.Errorf("command %q: output field %q must be lowercase snake_case", c.Name, f.Name)
		}
		if seen[f.Name] {
			return fmt.Errorf("command %q: output field %q duplicated (envelope fields are implicit)", c.Name, f.Name)
		}
		if f.Doc == "" {
			return fmt.Errorf("command %q: output field %q has no doc", c.Name, f.Name)
		}
		seen[f.Name] = true
	}
	return nil
}

// RunConfig returns the emit.RunConfig that executes this command
// under the §4.2 envelope. Both the CLI wiring and the test
// scaffolding go through here so there is exactly one place a
// command's metadata is bound to the runner.
//
// Stdin is left at its zero value (the runner defaults it to
// os.Stdin); callers that pipe a report in — checktest, and any
// future in-process host — set it on the returned config.
func (c Command) RunConfig(stdout, stderr io.Writer) emit.RunConfig {
	maxArgs := 0
	if c.Positional != nil {
		maxArgs = 1
	}
	run := c.Run
	return emit.RunConfig{
		Name:  "lookout " + c.Name,
		Flags: c.Flags,
		// A refused read that ends the run is worded like every other
		// refusal (#584), on the CLI and over MCP alike.
		Check: func(ctx context.Context, inv emit.Invocation) (int, error) {
			n, err := run(ctx, inv)
			return n, WordRefusal(err)
		},
		Help:           c.Help(),
		MaxArgs:        maxArgs,
		GraphBacked:    c.GraphBacked,
		CallerFiltered: c.CallerFiltered || c.GraphBacked,
		TimeoutDefault: c.TimeoutDefault,
		Stdout:         stdout,
		Stderr:         stderr,
	}
}
