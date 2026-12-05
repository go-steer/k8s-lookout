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

package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// The output-field glossary is served on demand rather than inside
// every tool description (issue #878). DESIGN §4.4: a description is a
// micro-skill ("when to reach for this"), and the per-field glossary is
// deep documentation that loads only when it is needed. The glossary
// was ~80% of the triage profile's schema and was re-sent on every
// model call; an agent eval found agents never asked for it once it
// moved behind a tool, and the cost per investigation fell 37% with
// accuracy unchanged.
const (
	// ExplainFieldsName is the server-native tool that serves the output
	// glossaries. It is not a registered command; it is advertised
	// whenever an advertised command declares output fields.
	ExplainFieldsName = "k8s_explain_fields"
	explainToolProp   = "tool"
	explainFieldsProp = "fields"
)

// explainCommand stands in for a registered command in the tool listing.
var explainCommand = checks.Command{Name: "explain fields", MCPName: ExplainFieldsName}

// glossaryCommands returns the advertised commands that declare output
// fields, in advertised order: the ones k8s_explain_fields can explain.
func glossaryCommands(cmds []checks.Command) []checks.Command {
	var out []checks.Command
	for _, c := range cmds {
		if len(c.Output) > 0 {
			out = append(out, c)
		}
	}
	return out
}

// explainFieldsTool advertises k8s_explain_fields over exactly the tools
// served alongside it, so the enum never names a tool the caller lacks.
func explainFieldsTool(cmds []checks.Command) *mcp.Tool {
	names := make([]any, 0, len(cmds))
	for _, c := range cmds {
		names = append(names, c.MCPName)
	}
	return &mcp.Tool{
		Name: ExplainFieldsName,
		Description: "Definitions of the output fields another lookout tool can emit, beyond the shared envelope (" +
			strings.Join(emit.EnvelopeFields(), ", ") + "). Only needed when a field in a result is unclear; " +
			"most field names say what they hold.",
		InputSchema: &jsonschema.Schema{
			Type:                 "object",
			Required:             []string{explainToolProp},
			AdditionalProperties: &jsonschema.Schema{Not: &jsonschema.Schema{}},
			Properties: map[string]*jsonschema.Schema{
				explainToolProp:   {Type: "string", Enum: names, Description: "the tool whose output fields to explain"},
				explainFieldsProp: {Type: "string", Description: "comma-separated field names; omit for all of the tool's fields"},
			},
		},
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}
}

// explainFields renders the glossary for one tool, optionally narrowed
// to the named fields. ok is false when the request names an unknown
// tool or field; the text then says what is valid.
func explainFields(cmds []checks.Command, tool, fields string) (text string, ok bool) {
	i := slices.IndexFunc(cmds, func(c checks.Command) bool { return c.MCPName == tool })
	if i < 0 {
		names := make([]string, 0, len(cmds))
		for _, c := range cmds {
			names = append(names, c.MCPName)
		}
		return fmt.Sprintf("lookout explain fields: unknown tool %q (want one of %s)", tool, strings.Join(names, ", ")), false
	}
	c := cmds[i]
	want := map[string]bool{}
	for _, f := range strings.Split(fields, ",") {
		if f = strings.TrimSpace(f); f != "" {
			want[f] = true
		}
	}
	var b strings.Builder
	for _, f := range c.Output {
		if len(want) > 0 && !want[f.Name] {
			continue
		}
		delete(want, f.Name)
		fmt.Fprintf(&b, "%s — %s\n", f.Name, mcpWord(c, f.Doc))
	}
	if len(want) > 0 {
		unknown := make([]string, 0, len(want))
		for f := range want {
			unknown = append(unknown, f)
		}
		slices.Sort(unknown)
		known := make([]string, 0, len(c.Output))
		for _, f := range c.Output {
			known = append(known, f.Name)
		}
		return fmt.Sprintf("lookout explain fields: %s does not emit %s (it emits %s)",
			tool, strings.Join(unknown, ", "), strings.Join(known, ", ")), false
	}
	return b.String(), true
}

func explainFieldsHandler(cmds []checks.Command, cfg config) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		start := cfg.log.now()
		var args struct {
			Tool   string `json:"tool"`
			Fields string `json:"fields"`
		}
		if raw := req.Params.Arguments; len(raw) > 0 {
			if err := json.Unmarshal(raw, &args); err != nil {
				return nil, invalidParams(fmt.Sprintf("arguments must be a JSON object with string %q and %q: %v",
					explainToolProp, explainFieldsProp, err))
			}
		}
		text, ok := explainFields(cmds, args.Tool, args.Fields)
		text = emit.MaskString(text) // every output surface passes the sanitizer, static docs included
		exit := emit.ExitData
		if !ok {
			exit = emit.ExitUsage
		}
		cfg.log.RecordFor("", "", ExplainFieldsName, exit, start, len(text), remoteAddrFromContext(ctx))
		return &mcp.CallToolResult{IsError: !ok, Content: []mcp.Content{&mcp.TextContent{Text: text}}}, nil
	}
}
