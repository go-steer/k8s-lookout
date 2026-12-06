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
	"encoding/json"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-steer/k8s-lookout/internal/mcpserver"
	"github.com/go-steer/k8s-lookout/internal/version"
	"github.com/go-steer/k8s-lookout/pkg/checks"
)

// triageHidden is what --profile=triage leaves out of each tool's
// schema (#884). Pinned here, against the real command set, because
// the list is the decision: a parameter added to a view, or dropped
// from one, should be a visible change to this test.
var triageHidden = map[string][]string{
	"k8s_scan":            {"include"},
	"k8s_triage_workload": {"cert_warn", "store_cluster", "lists", "lists_preflight"},
	"k8s_triage_delta":    {"cron_grace", "hpa_grace"},
	"k8s_resource_spec":   {"diff"},
}

func toolProps(t *testing.T, tool *mcp.Tool) map[string]any {
	t.Helper()
	raw, err := json.Marshal(tool.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var s struct {
		Properties map[string]any `json:"properties"`
	}
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	return s.Properties
}

// triageServer is the server `lookout mcp --profile=triage` builds.
func triageServer(t *testing.T) *mcp.Server {
	t.Helper()
	reg := checks.Default()
	sel, err := mcpserver.ResolveTools(reg, "triage", "")
	if err != nil {
		t.Fatal(err)
	}
	return mcpserver.New(reg, version.Semver(), mcpserver.WithTools(sel), mcpserver.WithViews(mcpserver.ResolveViews("triage", "")))
}

func TestTriageProfileView(t *testing.T) {
	triage := map[string]*mcp.Tool{}
	for _, tool := range listToolsFor(t, triageServer(t)).Tools {
		triage[tool.Name] = tool
	}
	full := map[string]*mcp.Tool{}
	for _, tool := range listToolsFor(t, mcpserver.New(checks.Default(), version.Semver())).Tools {
		full[tool.Name] = tool
	}

	// The one tool in the profile that reads live usage (#884).
	if triage["k8s_resource_top"] == nil {
		t.Error("the triage profile does not serve k8s_resource_top")
	}
	// The long-tail fallback (#898): any one object in one call, and a
	// description that sends the agent to the bundle first.
	if tool := triage["k8s_resource_spec"]; tool == nil {
		t.Error("the triage profile does not serve k8s_resource_spec")
	} else if !strings.Contains(tool.Description, "AFTER k8s_triage_workload") {
		t.Errorf("triage k8s_resource_spec description does not defer to the bundle:\n%s", tool.Description)
	}
	if strings.Contains(full["k8s_resource_spec"].Description, "AFTER k8s_triage_workload") {
		t.Errorf("the full surface took the triage view's description:\n%s", full["k8s_resource_spec"].Description)
	}
	// The playbooks open an incident with `bundle --incident=<inject>`,
	// so the incident agent's profile must keep advertising it.
	if tool := triage["k8s_triage_workload"]; tool != nil {
		if _, ok := toolProps(t, tool)["incident"]; !ok {
			t.Error("--profile=triage hides k8s_triage_workload incident, which the playbooks lead with")
		}
	}

	for name, hidden := range triageHidden {
		if triage[name] == nil || full[name] == nil {
			t.Fatalf("%s is not served on both surfaces", name)
		}
		for _, p := range hidden {
			if _, ok := toolProps(t, triage[name])[p]; ok {
				t.Errorf("--profile=triage still advertises %s %s", name, p)
			}
			if _, ok := toolProps(t, full[name])[p]; !ok {
				t.Errorf("the full surface lost %s %s", name, p)
			}
		}
	}
	// The scan description stops naming the opt-in groups but still
	// says where posture lives.
	desc := triage["k8s_scan"].Description
	if strings.Contains(desc, "include") {
		t.Errorf("triage k8s_scan description still advertises include:\n%s", desc)
	}
	if !strings.Contains(desc, "--profile=audit") {
		t.Errorf("triage k8s_scan description lost its pointer to the audit profile:\n%s", desc)
	}
	if !strings.Contains(full["k8s_scan"].Description, "include=audit") {
		t.Errorf("full k8s_scan description lost the opt-in groups:\n%s", full["k8s_scan"].Description)
	}

	// deploy/mcp and the chart serve --profile=triage --tools=audit,…:
	// the audit profile is selected too, and it is what scan include=
	// is for, so there scan keeps it while the bundle still sheds its
	// knobs.
	reg := checks.Default()
	sel, err := mcpserver.ResolveTools(reg, "triage", "audit")
	if err != nil {
		t.Fatal(err)
	}
	both := map[string]*mcp.Tool{}
	for _, tool := range listToolsFor(t, mcpserver.New(reg, version.Semver(), mcpserver.WithTools(sel), mcpserver.WithViews(mcpserver.ResolveViews("triage", "audit")))).Tools {
		both[tool.Name] = tool
	}
	if _, ok := toolProps(t, both["k8s_scan"])["include"]; !ok {
		t.Error("--profile=triage --tools=audit hides k8s_scan include, which the audit profile is for")
	}
	if _, ok := toolProps(t, both["k8s_triage_workload"])["lists"]; ok {
		t.Error("--profile=triage --tools=audit advertises k8s_triage_workload lists")
	}

	// Only a parameter the caller could actually pass is worth hiding:
	// a server-scoped flag is already out of every schema.
	for _, c := range checks.All() {
		for profile, v := range c.MCPProfileViews {
			for _, f := range v.Hide {
				if mcpserver.IsServerScopedFlag(f) {
					t.Errorf("%s: the %s view hides --%s, which is server-scoped and never in a schema", c.Name, profile, f)
				}
			}
		}
	}
}

// A triage client that passes a hidden parameter is served as before
// (docs/cli-stability-policy.md: released parameters are Stable). The
// calls use a wrongly typed value so they stop at validation, before
// any cluster read: the error must be the parameter's own validation,
// never "unknown argument".
func TestTriageProfileStillAcceptsHiddenParameters(t *testing.T) {
	cs := connectFor(t, triageServer(t))
	for _, tc := range []struct {
		tool string
		args map[string]any
		want string
	}{
		{"k8s_scan", map[string]any{"include": 1}, `argument "include" must be a string`},
		{"k8s_triage_workload", map[string]any{"workload": "Deployment/prod/api", "lists": true}, `argument "lists" must be a string`},
		{"k8s_triage_workload", map[string]any{"workload": "Deployment/prod/api", "lists_preflight": "yes"}, `argument "lists_preflight" must be a boolean`},
		{"k8s_triage_workload", map[string]any{"workload": "Deployment/prod/api", "cert_warn": "soon"}, `"cert_warn"`},
		{"k8s_triage_workload", map[string]any{"workload": "Deployment/prod/api", "store_cluster": 7}, `argument "store_cluster" must be a string`},
		{"k8s_triage_delta", map[string]any{"hpa_grace": "soon"}, `"hpa_grace"`},
		{"k8s_triage_delta", map[string]any{"cron_grace": "soon"}, `"cron_grace"`},
	} {
		_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tc.tool, Arguments: tc.args})
		if err == nil {
			t.Errorf("%s %v: accepted an invalid value", tc.tool, tc.args)
			continue
		}
		if strings.Contains(err.Error(), "unknown argument") || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s %v: got %v, want the parameter's own validation (%s)", tc.tool, tc.args, err, tc.want)
		}
	}
}

func connectFor(t *testing.T, server *mcp.Server) *mcp.ClientSession {
	t.Helper()
	serverT, clientT := mcp.NewInMemoryTransports()
	if _, err := server.Connect(t.Context(), serverT, nil); err != nil {
		t.Fatalf("server connect: %v", err)
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0"}, nil)
	cs, err := client.Connect(t.Context(), clientT, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

// A node handed to the bundle is refused before any cluster read, with
// a pointer an MCP client can act on: tool names, and property names
// rather than CLI flags (#883).
func TestTriageWorkloadOnANodePointsAtNodeReads(t *testing.T) {
	cs := connectFor(t, triageServer(t))
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{
		Name:      "k8s_triage_workload",
		Arguments: map[string]any{"workload": "Node/gke-pool-1-abc"},
	})
	if err == nil {
		t.Fatal("a Node target was accepted")
	}
	for _, want := range []string{"cluster-scoped", "k8s_resource_spec", "k8s_triage_delta", "k8s_resource_top", "all_namespaces"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error lacks %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), " -A") {
		t.Errorf("error still speaks CLI flags on MCP: %v", err)
	}
}
