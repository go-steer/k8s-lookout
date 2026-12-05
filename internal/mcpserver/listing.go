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
	"encoding/json"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-steer/k8s-lookout/pkg/checks"
)

// ToolListing renders what a selection would advertise, one line per
// tool, with the bytes of tools/list JSON each contributes and the
// total.
//
// The cost is the point of the profile flags, so it is printed rather
// than described: a reader comparing `--list-tools` against
// `--profile=triage --list-tools` sees the actual number the model
// pays on every turn, not an assurance that it went down.
func ToolListing(reg *checks.Registry, tools map[string]bool) string {
	return toolListing(reg, tools, nil, false, nil)
}

// MultiClusterToolListing is ToolListing for a multi-cluster endpoint
// (#700): every schema carries the cluster argument, and
// k8s_list_clusters is advertised too.
func MultiClusterToolListing(reg *checks.Registry, tools map[string]bool) string {
	return toolListing(reg, tools, nil, true, nil)
}

// ToolListingFor renders the advertised surface taking configured
// server-scoped path flags (#867) and the selected profiles' views of
// each tool (#884) into account, matching what New serves.
func ToolListingFor(reg *checks.Registry, tools map[string]bool, flags ServerFlags, multi bool, v Views) string {
	return toolListing(reg, tools, &flags, multi, v)
}

func toolListing(reg *checks.Registry, tools map[string]bool, flags *ServerFlags, multi bool, v Views) string {
	var b strings.Builder
	var cmds []checks.Command
	if flags != nil {
		cmds = AdvertisedFor(reg, tools, *flags)
	} else {
		cmds = Advertised(reg, tools)
	}
	total, count := 0, len(cmds)
	if multi {
		n := marshaledBytes(listClustersTool())
		fmt.Fprintf(&b, "%-26s %7d  %s\n", listClustersName, n, listClustersCommand.Name)
		total += n
		count++
	}
	if gc := glossaryCommands(cmds); len(gc) > 0 {
		n := marshaledBytes(explainFieldsTool(gc))
		fmt.Fprintf(&b, "%-26s %7d  %s\n", ExplainFieldsName, n, explainCommand.Name)
		total += n
		count++
	}
	for _, c := range cmds {
		n := toolBytes(c, multi, v)
		fmt.Fprintf(&b, "%-26s %7d  %s\n", c.MCPName, n, c.Name)
		total += n
	}
	fmt.Fprintf(&b, "%-26s %7d  advertised on every model call\n",
		fmt.Sprintf("%d tools", count), total)
	return b.String()
}

// SchemaBytes is the total tools/list payload a selection advertises.
// It is the number the profile flags exist to move, so it is
// available to anything that wants to assert on it rather than
// buried in the listing's formatting. v are the profiles whose views
// of each tool (#884) are measured; nil measures every tool in full.
func SchemaBytes(reg *checks.Registry, tools map[string]bool, v Views) int {
	total := 0
	cmds := Advertised(reg, tools)
	if gc := glossaryCommands(cmds); len(gc) > 0 {
		total += marshaledBytes(explainFieldsTool(gc))
	}
	for _, c := range cmds {
		total += toolBytes(c, false, v)
	}
	return total
}

// toolBytes is the serialized size of one tool as it appears in a
// tools/list response — name, micro-skill description, input schema,
// annotations. Marshaling the real mcp.Tool rather than measuring the
// pieces means the number tracks the wire shape even if the SDK
// changes it.
func toolBytes(c checks.Command, multi bool, v Views) int {
	return marshaledBytes(&mcp.Tool{
		Name:        c.MCPName,
		Description: toolDescription(c, v),
		InputSchema: toolSchema(c, multi, v),
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: !c.Writes},
	})
}

func marshaledBytes(tool *mcp.Tool) int {
	raw, err := json.Marshal(tool)
	if err != nil {
		// Every field is a string, a bool, or a schema the same
		// marshaler already produced for the server; there is no
		// input that reaches here and fails.
		return 0
	}
	return len(raw)
}
