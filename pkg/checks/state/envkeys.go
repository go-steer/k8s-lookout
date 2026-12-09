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

package state

import "sort"

// EnvFromKeys is the key names an envFrom source supplies to a
// container's environment: a ConfigMap's data keys (the kubelet does
// not put binaryData into the environment) or a Secret's data keys,
// sorted. It reads the List pass's trimmed objects, which keep every
// key name and drop the values (trimEdgeConfigMap, trimEdgeSecret), so
// no value is reachable from here. ok is false when the kind's List
// was not read (refused or deselected): the keys are unknown. A source
// the List read and did not find supplies nothing (nil, true) — that
// is edge.missing_ref's story.
func (c *Cluster) EnvFromKeys(kind, namespace, name string) ([]string, bool) {
	var keys []string
	switch kind {
	case "ConfigMap":
		if c.ix.unread("", "configmaps") {
			return nil, false
		}
		if cm := c.ix.configMaps[key(namespace, name)]; cm != nil {
			for k := range cm.Data {
				keys = append(keys, k)
			}
		}
	case "Secret":
		if c.ix.unread("", "secrets") {
			return nil, false
		}
		if s := c.ix.secrets[key(namespace, name)]; s != nil {
			for k := range s.Data {
				keys = append(keys, k)
			}
			// stringData is write-only (the API server merges it into
			// data), so only an object built in-process carries it.
			for k := range s.StringData {
				if _, dup := s.Data[k]; !dup {
					keys = append(keys, k)
				}
			}
		}
	default:
		return nil, false
	}
	sort.Strings(keys)
	return keys, true
}
