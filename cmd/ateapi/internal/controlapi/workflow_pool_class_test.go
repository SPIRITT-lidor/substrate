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
	"context"
	"errors"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

func testPool(name string, lbls map[string]string, class atev1.SandboxClass) *atev1.WorkerPool {
	p := &atev1.WorkerPool{ObjectMeta: metav1.ObjectMeta{Namespace: "ate-system", Name: name, Labels: lbls}}
	if class != "" {
		p.Spec.SandboxClasses = []atev1.WorkerPoolSandboxClass{{Name: class}}
	}
	return p
}

func listPools(pools ...*atev1.WorkerPool) workerPoolLister {
	return func(labels.Selector) ([]*atev1.WorkerPool, error) { return pools, nil }
}

func TestSelectedPoolClass(t *testing.T) {
	kata := testPool("substrate-kata", map[string]string{"workload": "substrate-kata"}, atev1.SandboxClassMicroVM)
	lab := testPool("substrate-lab", map[string]string{"workload": "substrate-lab"}, "")
	kataSel := labels.SelectorFromSet(labels.Set{"workload": "substrate-kata"})
	for _, tt := range []struct {
		name string
		list workerPoolLister
		c    scheduling.Constraints
		want string
	}{
		{name: "actor selector names the microvm pool", list: listPools(lab, kata), c: scheduling.Constraints{ActorSelector: kataSel}, want: "microvm"},
		{name: "template selector names the microvm pool", list: listPools(lab, kata), c: scheduling.Constraints{TemplateSelector: kataSel, ActorSelector: labels.Everything()}, want: "microvm"},
		{name: "classless pool runs gvisor", list: listPools(lab, kata), c: scheduling.Constraints{ActorSelector: labels.SelectorFromSet(labels.Set{"workload": "substrate-lab"})}, want: "gvisor"},
		{name: "pools of different classes name none", list: listPools(lab, kata), c: scheduling.Constraints{ActorSelector: labels.Everything()}, want: ""},
		{name: "selectors that disagree match no pool", list: listPools(lab, kata), c: scheduling.Constraints{TemplateSelector: kataSel, ActorSelector: labels.SelectorFromSet(labels.Set{"workload": "substrate-lab"})}, want: ""},
		{name: "no lister", c: scheduling.Constraints{ActorSelector: kataSel}, want: ""},
		{name: "list error", list: func(labels.Selector) ([]*atev1.WorkerPool, error) { return nil, errors.New("not synced") }, c: scheduling.Constraints{ActorSelector: kataSel}, want: ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := &ActorWorkflow{listWorkerPools: tt.list}
			if got := w.selectedPoolClass(tt.c); got != tt.want {
				t.Errorf("selectedPoolClass() = %q, want %q", got, tt.want)
			}
		})
	}
}

// coldBootMiss is a scheduling source and actor store with no workers and no
// claims: every placement misses on capacity.
type coldBootMiss struct{ actorWorkflowStore }

func (coldBootMiss) Workers() ([]*ateapi.Worker, error) { return nil, nil }

func (coldBootMiss) FindWorkerHostingActor(context.Context, string) (string, error) {
	return "", store.ErrNotFound
}

// A cold boot has no snapshot to take its class from. Its no_capacity miss
// names the class of the pool its selector asks for, so a pool that scales on
// that class wakes from zero; it still carries no pool key.
func TestAssignWorkerAttempt_ColdBootNoCapacityNamesSelectedPoolClass(t *testing.T) {
	ctx := context.Background()
	inst, reader := newTestInstruments(t)
	w := &ActorWorkflow{
		store: coldBootMiss{}, scheduler: scheduling.New(coldBootMiss{}), instruments: inst,
		listWorkerPools: listPools(
			testPool("substrate-lab", map[string]string{"workload": "substrate-lab"}, ""),
			testPool("substrate-kata", map[string]string{"workload": "substrate-kata"}, atev1.SandboxClassMicroVM)),
	}
	actor := &ateapi.Actor{
		Metadata:       &ateapi.ResourceMetadata{Atespace: "team-a", Name: "kata", Uid: "actor-uid"},
		WorkerSelector: &ateapi.Selector{MatchLabels: map[string]string{"workload": "substrate-kata"}},
	}
	_, _, err := w.assignWorkerAttempt(ctx, resources.ActorRef{Atespace: "team-a", Name: "kata"}, actor, &ateapi.ActorTemplate{}, store.Precondition{})
	if apierror.Code(err) != codes.ResourceExhausted {
		t.Fatalf("assignWorkerAttempt() error = %v, want ResourceExhausted", err)
	}
	dp := singleHistogramDP(t, reader, schedulerAssignmentMetric)
	if got, _ := attrString(dp, ateattr.SchedulerOutcomeKey); got != ateattr.SchedulerOutcomeNoCapacity {
		t.Errorf("outcome = %q, want %q", got, ateattr.SchedulerOutcomeNoCapacity)
	}
	if got, ok := attrString(dp, ateattr.SandboxClassKey); !ok || got != "microvm" {
		t.Errorf("sandbox class = %q (set %v), want microvm", got, ok)
	}
	if _, ok := attrString(dp, ateattr.WorkerPoolNameKey); ok {
		t.Errorf("no_capacity carries a pool name: %v", dp.Attributes)
	}
}
