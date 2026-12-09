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

package checks

// Which source sets an environment variable (#910). A container can
// name the same variable more than once: in env and through an envFrom
// ConfigMap or Secret, twice in env, or in two envFrom sources. The
// kubelet resolves it by a fixed precedence: envFrom sources in order,
// a later one over an earlier one, then env entries in order, each
// over everything before it. The spec section shows env= and
// env_from= side by side but not that one hides the other, and an
// agent that cannot tell which wins will hedge, or advise editing the
// ConfigMap that is shadowed and changes nothing.
//
// env_shadows= names each variable set more than once with the source
// that wins and the ones it hides: DB_HOST(env over
// ConfigMap/reconciler-config). Names only: the values are not read,
// and an envFrom source's key names are what its own keys= already
// shows. An envFrom source contributes only when its key names are
// known — the bundle read the object — so `triage spec`, which reads
// the one target, shows duplicate env entries only, and a source whose
// List was refused adds nothing rather than a guess.

import (
	"sort"
	"strconv"
	"strings"
)

// EnvSource is one envFrom entry of a container, in spec order.
type EnvSource struct {
	Kind   string // "ConfigMap" or "Secret"
	Name   string
	Prefix string
}

// EnvKeys resolves the key names an envFrom source supplies. ok is
// false when the source's keys are not known (not read, or the read
// was refused); the source then contributes nothing.
type EnvKeys func(kind, name string) (keys []string, ok bool)

// maxEnvShadows bounds env_shadows. A container that sets more than
// a handful of variables twice is generated config; the count is what
// matters past this.
const maxEnvShadows = 8

// envSourceEnv labels an explicit env entry in env_shadows.
const envSourceEnv = "env"

// EnvShadows renders env_shadows for one container: env is the
// container's env entry names in spec order, from its envFrom
// sources, keys the key-name resolver (nil: envFrom sources are not
// resolved). "" when no variable is set more than once.
func EnvShadows(env []string, from []EnvSource, keys EnvKeys) string {
	setters := map[string][]string{} // var -> sources, lowest precedence first
	if keys != nil {
		for _, s := range from {
			names, ok := keys(s.Kind, s.Name)
			if !ok {
				continue
			}
			label := s.Kind + "/" + s.Name
			for _, k := range names {
				v := s.Prefix + k
				// The same object listed twice in envFrom resolves to
				// itself: no shadowing to report.
				if prev := setters[v]; len(prev) > 0 && prev[len(prev)-1] == label {
					continue
				}
				setters[v] = append(setters[v], label)
			}
		}
	}
	for _, name := range env {
		if name != "" {
			setters[name] = append(setters[name], envSourceEnv)
		}
	}

	var vars []string
	for v, s := range setters {
		if len(s) > 1 {
			vars = append(vars, v)
		}
	}
	if len(vars) == 0 {
		return ""
	}
	sort.Strings(vars)
	out := make([]string, 0, min(len(vars), maxEnvShadows)+1)
	for i, v := range vars {
		if i == maxEnvShadows {
			out = append(out, "+"+strconv.Itoa(len(vars)-maxEnvShadows)+" more")
			break
		}
		out = append(out, v+"("+shadowChain(setters[v])+")")
	}
	return strings.Join(out, ",")
}

// shadowChain renders one variable's setters as "<winner> over
// <hidden>+<hidden>", the hidden sources nearest the winner first. A
// duplicate env entry reads "env over earlier env": the last one in
// spec order wins.
func shadowChain(s []string) string {
	winner := s[len(s)-1]
	hidden := make([]string, 0, len(s)-1)
	for i := len(s) - 2; i >= 0; i-- {
		h := s[i]
		if h == envSourceEnv {
			h = "earlier env"
		}
		if len(hidden) > 0 && hidden[len(hidden)-1] == h {
			continue
		}
		hidden = append(hidden, h)
	}
	return winner + " over " + strings.Join(hidden, "+")
}

// envShadowsOf is env_shadows for one sanitized container map, with
// no envFrom key resolution: what `triage spec` can say from the
// object alone — duplicate env entries.
func envShadowsOf(c map[string]any) string {
	return EnvShadows(envNames(subSlice(c, "env")), nil, nil)
}

func envNames(env []any) []string {
	var out []string
	for _, e := range env {
		if em, ok := e.(map[string]any); ok {
			out = append(out, str(em, "name"))
		}
	}
	return out
}
