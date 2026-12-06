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

package bundle

import (
	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// entryServiceSpec renders the Service a bundle target was resolved
// from — `--workload=Service/...`, or an --incident opened on a
// Service — as one more spec.resource line: its type when not
// ClusterIP, selector, and ports as name:port->targetPort/proto (#900).
//
// Resolving the target to the workload behind the Service used to drop
// the Service itself, and with it the one field a routing fault often
// lives in: the agent saw the containers' ports but never the
// targetPort aimed at them, and hedged between a selector and a port
// mismatch. The Service is what the caller asked about, so it stays in
// view; whether its ports actually resolve is the edges section's
// claim (edge.target_port_unresolved), which covers every Service
// routing to the workload, this one included.
//
// Nil when the target was not a Service, or the Service is gone from
// the List pass (resolution would have failed first).
func entryServiceSpec(cluster *state.Cluster, given emit.WorkloadRef) ([]emit.Finding, error) {
	if given.Kind != "Service" {
		return nil, nil
	}
	svc := cluster.ServiceObject(given.Namespace, given.Name)
	if svc == nil {
		return nil, nil
	}
	return checks.SpecFindings("Service", svc.Namespace, svc.Name, svc)
}
