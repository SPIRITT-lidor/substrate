// Copyright 2026 The Substrate Authors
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

package controlapi

import (
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"k8s.io/apimachinery/pkg/labels"
)

// workerPoolLister lists WorkerPools (a WorkerPool lister's List).
type workerPoolLister func(labels.Selector) ([]*atev1.WorkerPool, error)

// SetWorkerPoolLister lets a cold boot's no_capacity miss name the sandbox
// class of the WorkerPools its selectors match. list is a WorkerPool lister's
// List; without it such a miss carries no class.
func (s *RPCService) SetWorkerPoolLister(list func(labels.Selector) ([]*atev1.WorkerPool, error)) {
	s.actorWorkflow.listWorkerPools = list
}

// selectedPoolClass returns the sandbox class of the WorkerPools whose labels
// (their workers' labels) match both of c's selectors, or "" when no pool
// matches, the matching pools run different classes, or none can be listed.
// A pool without a class runs gVisor, as ate.workerpool.workers reports it.
func (w *ActorWorkflow) selectedPoolClass(c scheduling.Constraints) string {
	if w.listWorkerPools == nil {
		return ""
	}
	pools, err := w.listWorkerPools(labels.Everything())
	if err != nil {
		return ""
	}
	class := ""
	for _, p := range pools {
		set := labels.Set(p.GetLabels())
		if (c.TemplateSelector != nil && !c.TemplateSelector.Matches(set)) ||
			(c.ActorSelector != nil && !c.ActorSelector.Matches(set)) {
			continue
		}
		poolClass := string(p.Spec.DefaultSandboxClass())
		if poolClass == "" {
			poolClass = string(atev1.SandboxClassGvisor)
		}
		switch class {
		case "":
			class = poolClass
		case poolClass:
		default:
			return ""
		}
	}
	return class
}
