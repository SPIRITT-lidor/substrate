// Copyright 2026 The Agent Substrate Authors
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

package workerservice

import (
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/ateletauth/ateletauthtest"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
)

const (
	suspendAtespace = "team-a"
	suspendActor    = "actor-1"
)

// seedHostedActor stores an actor assigned to workerName, as the placement
// path leaves one that is RUNNING. An empty workerName seeds an actor with no
// assignment at all, which is how a SUSPENDED or CRASHED one looks.
func seedHostedActor(t *testing.T, st store.Interface, workerName string) *ateapi.Actor {
	t.Helper()
	actorStatus := &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED}
	if workerName != "" {
		actorStatus = &ateapi.ActorStatus{
			State: ateapi.ActorState_ACTOR_STATE_RUNNING,
			WorkerAssignment: &ateapi.WorkerAssignment{
				Worker:          &ateapi.ObjectRef{Name: workerName},
				WorkerNamespace: "ate-system",
				WorkerPool:      "pool-1",
				WorkerPod:       "worker-pod-1",
				WorkerPodUid:    workerName,
			},
		}
	}
	return storetest.MustCreateActor(t, context.Background(), st, &ateapi.Actor{
		Metadata: &ateapi.ResourceMetadata{Atespace: suspendAtespace, Name: suspendActor},
		Status:   actorStatus,
	})
}

func suspendRequest(actorUID string) *ateapi.RequestActorSuspendRequest {
	return &ateapi.RequestActorSuspendRequest{
		Worker:   &ateapi.ObjectRef{Name: testWorkerName},
		Actor:    &ateapi.ObjectRef{Atespace: suspendAtespace, Name: suspendActor},
		ActorUid: actorUID,
	}
}

// The point of the whole path: a worker asks, and the control plane runs the
// same suspend a client would have asked for.
func TestRequestActorSuspend(t *testing.T) {
	st, cleanup := storetest.SetupTestStore(t)
	defer cleanup()
	seedReportedWorker(t, st, testNode, &ateapi.WorkerResources{Actors: 1})
	actor := seedHostedActor(t, st, testWorkerName)
	suspended := &ateapi.Actor{
		Metadata: actor.GetMetadata(),
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	}
	control := &fakeControl{resp: &ateapi.SuspendActorResponse{Actor: suspended}}
	s := New(st, control, testAteletSPIFFEID, nil, "", nil, preview.NewForTest(t))

	got, err := s.RequestActorSuspend(
		ateletauthtest.ContextWith(ateletauthtest.CertOn(t, testNode)),
		suspendRequest(actor.GetMetadata().GetUid()))
	if err != nil {
		t.Fatalf("RequestActorSuspend() failed: %v", err)
	}
	want := []*ateapi.SuspendActorRequest{{
		Actor:   &ateapi.ObjectRef{Atespace: suspendAtespace, Name: suspendActor},
		Options: &ateapi.SuspendOptions{Uid: actor.GetMetadata().GetUid(), Version: actor.GetMetadata().GetVersion()},
	}}
	if diff := cmp.Diff(want, control.calls, protocmp.Transform()); diff != "" {
		t.Errorf("suspend calls mismatch (-want +got):\n%s", diff)
	}
	// The caller gets the actor as the workflow left it, so a worker can see
	// whether the suspend it asked for actually happened.
	if diff := cmp.Diff(suspended, got.GetActor(), protocmp.Transform()); diff != "" {
		t.Errorf("returned actor mismatch (-want +got):\n%s", diff)
	}
}

// A worker may speak only for what it hosts, and the store is what says so.
// Each of these is reported as absent rather than forbidden, so a caller learns
// nothing about actors that are not its own.
func TestRequestActorSuspend_OnlyForHostedActors(t *testing.T) {
	const otherWorker = "3b9f1e77-2c4d-4a80-91be-6d5c8f0a7e21"

	tests := []struct {
		name string
		// node the caller's certificate names, and the worker the actor is
		// assigned to in the store.
		callerNode     string
		assignedWorker string
		// uid the request claims; empty means the actor's real one.
		requestedUID string
	}{
		{name: "worker on another node", callerNode: "some-other-node", assignedWorker: testWorkerName},
		{name: "actor hosted by another worker", callerNode: testNode, assignedWorker: otherWorker},
		{name: "actor has no worker", callerNode: testNode, assignedWorker: ""},
		{name: "stale actor incarnation", callerNode: testNode, assignedWorker: testWorkerName, requestedUID: otherWorker},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, cleanup := storetest.SetupTestStore(t)
			defer cleanup()
			seedReportedWorker(t, st, testNode, &ateapi.WorkerResources{Actors: 1})
			actor := seedHostedActor(t, st, tc.assignedWorker)
			control := &fakeControl{}
			s := New(st, control, testAteletSPIFFEID, nil, "", nil, preview.NewForTest(t))

			uid := tc.requestedUID
			if uid == "" {
				uid = actor.GetMetadata().GetUid()
			}
			_, err := s.RequestActorSuspend(
				ateletauthtest.ContextWith(ateletauthtest.CertOn(t, tc.callerNode)),
				suspendRequest(uid))
			if got := apierror.Code(err); got != codes.NotFound {
				t.Fatalf("code = %v (err %v), want NotFound", got, err)
			}
			if len(control.calls) != 0 {
				t.Errorf("refused request still reached the suspend: %v", control.calls)
			}
		})
	}
}

func TestRequestActorSuspend_Errors(t *testing.T) {
	st, cleanup := storetest.SetupTestStore(t)
	defer cleanup()
	seedReportedWorker(t, st, testNode, &ateapi.WorkerResources{Actors: 1})
	actor := seedHostedActor(t, st, testWorkerName)
	uid := actor.GetMetadata().GetUid()
	control := &fakeControl{}
	s := New(st, control, testAteletSPIFFEID, nil, "", nil, preview.NewForTest(t))
	authed := ateletauthtest.ContextWith(ateletauthtest.CertOn(t, testNode))

	tests := []struct {
		name string
		ctx  context.Context
		req  *ateapi.RequestActorSuspendRequest
		want codes.Code
	}{
		{"unauthenticated", ateletauthtest.ContextWith(nil), suspendRequest(uid), codes.Unauthenticated},
		{"no worker ref", authed, &ateapi.RequestActorSuspendRequest{
			Actor:    &ateapi.ObjectRef{Atespace: suspendAtespace, Name: suspendActor},
			ActorUid: uid,
		}, codes.InvalidArgument},
		{"atespaced worker ref", authed, &ateapi.RequestActorSuspendRequest{
			Worker:   &ateapi.ObjectRef{Atespace: suspendAtespace, Name: testWorkerName},
			Actor:    &ateapi.ObjectRef{Atespace: suspendAtespace, Name: suspendActor},
			ActorUid: uid,
		}, codes.InvalidArgument},
		{"no actor ref", authed, &ateapi.RequestActorSuspendRequest{
			Worker:   &ateapi.ObjectRef{Name: testWorkerName},
			ActorUid: uid,
		}, codes.InvalidArgument},
		{"actor ref without atespace", authed, &ateapi.RequestActorSuspendRequest{
			Worker:   &ateapi.ObjectRef{Name: testWorkerName},
			Actor:    &ateapi.ObjectRef{Name: suspendActor},
			ActorUid: uid,
		}, codes.InvalidArgument},
		// Without a UID the request could outlive the actor it was made about
		// and suspend whatever took its name, so an absent one is refused
		// rather than treated as "whichever is there now".
		{"no actor uid", authed, suspendRequest(""), codes.InvalidArgument},
		{"absent worker", authed, &ateapi.RequestActorSuspendRequest{
			Worker:   &ateapi.ObjectRef{Name: "5c7e2a91-3d4b-4f60-8a1c-2e9b7d0f4a63"},
			Actor:    &ateapi.ObjectRef{Atespace: suspendAtespace, Name: suspendActor},
			ActorUid: uid,
		}, codes.NotFound},
		{"absent actor", authed, &ateapi.RequestActorSuspendRequest{
			Worker:   &ateapi.ObjectRef{Name: testWorkerName},
			Actor:    &ateapi.ObjectRef{Atespace: suspendAtespace, Name: "no-such-actor"},
			ActorUid: uid,
		}, codes.NotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.RequestActorSuspend(tc.ctx, tc.req)
			if got := apierror.Code(err); got != tc.want {
				t.Errorf("code = %v (err %v), want %v", got, err, tc.want)
			}
		})
	}
	if len(control.calls) != 0 {
		t.Errorf("a malformed or unauthorized request reached the suspend: %v", control.calls)
	}
}

// The suspend is a proposal, and the control plane's refusal is the answer: a
// request that loses a race to a resume, suspend, or delete comes back as what
// the workflow said, not as something the worker has to interpret. The
// exception is an Actor the caller no longer hosts, which is NotFound as
// before the suspend.
func TestRequestActorSuspend_PassesThroughTheWorkflowsRefusal(t *testing.T) {
	tests := []struct {
		name       string
		controlErr error
		recreate   bool
		want       codes.Code
	}{
		{name: "refused", controlErr: apierror.FailedPrecondition("Actor is RESUMING"), want: codes.FailedPrecondition},
		{name: "lease contention", controlErr: apierror.Aborted("concurrent update conflict, please retry"), want: codes.Aborted},
		{name: "actor recreated", controlErr: apierror.Aborted("Actor does not have uid"), recreate: true, want: codes.NotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, cleanup := storetest.SetupTestStore(t)
			defer cleanup()
			seedReportedWorker(t, st, testNode, &ateapi.WorkerResources{Actors: 1})
			actor := seedHostedActor(t, st, testWorkerName)
			control := &fakeControl{err: tc.controlErr}
			if tc.recreate {
				control.onSuspend = func() {
					// The store deletes only an Actor with no assignment.
					if _, err := st.UpdateActor(ctx, resources.ActorRefFromActor(actor), store.PreconditionFrom(actor), func(a *ateapi.Actor) error {
						a.Status = &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED}
						return nil
					}); err != nil {
						t.Fatalf("UpdateActor() failed: %v", err)
					}
					if _, err := st.DeleteActor(ctx, resources.ActorRefFromActor(actor), store.Precondition{}); err != nil {
						t.Fatalf("DeleteActor() failed: %v", err)
					}
					seedHostedActor(t, st, testWorkerName)
				}
			}
			s := New(st, control, testAteletSPIFFEID, nil, "", nil, preview.NewForTest(t))

			_, err := s.RequestActorSuspend(
				ateletauthtest.ContextWith(ateletauthtest.CertOn(t, testNode)),
				suspendRequest(actor.GetMetadata().GetUid()))
			if got := apierror.Code(err); got != tc.want {
				t.Fatalf("code = %v (err %v), want %v", got, err, tc.want)
			}
		})
	}
}

// seedActivation gives the hosted actor's assignment an activation, as the
// resume workflow leaves it when the actor becomes RUNNING.
func seedActivation(t *testing.T, st store.Interface, actor *ateapi.Actor, activationUID string) *ateapi.Actor {
	t.Helper()
	updated, err := st.UpdateActor(context.Background(), resources.ActorRefFromActor(actor), store.PreconditionFrom(actor), func(a *ateapi.Actor) error {
		a.Status.WorkerAssignment.ActorActivationUid = activationUID
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateActor() failed: %v", err)
	}
	return updated
}

const (
	activationA = "0d3c8f4e-7b21-4a5e-9c36-1f2e3d4c5b6a"
	activationB = "9e8d7c6b-5a49-4382-a716-0f1e2d3c4b5a"
)

// The worker's mode reaches the workflow; its uid and version do not. The
// preconditions stay the ones this server read.
func TestRequestActorSuspend_ModeReachesTheWorkflowAndPreconditionsStayOurs(t *testing.T) {
	for _, mode := range []ateapi.DurabilityMode{
		ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
		ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			st, cleanup := storetest.SetupTestStore(t)
			defer cleanup()
			seedReportedWorker(t, st, testNode, &ateapi.WorkerResources{Actors: 1})
			actor := seedHostedActor(t, st, testWorkerName)
			control := &fakeControl{resp: &ateapi.SuspendActorResponse{Actor: actor}}
			s := New(st, control, testAteletSPIFFEID, nil, "", nil, preview.NewForTest(t))

			req := suspendRequest(actor.GetMetadata().GetUid())
			req.Options = &ateapi.SuspendOptions{
				Mode:    mode,
				Uid:     activationB, // any other well-formed uid
				Version: actor.GetMetadata().GetVersion() + 7,
			}
			if _, err := s.RequestActorSuspend(ateletauthtest.ContextWith(ateletauthtest.CertOn(t, testNode)), req); err != nil {
				t.Fatalf("RequestActorSuspend() failed: %v", err)
			}
			want := []*ateapi.SuspendActorRequest{{
				Actor: &ateapi.ObjectRef{Atespace: suspendAtespace, Name: suspendActor},
				Options: &ateapi.SuspendOptions{
					Mode:    mode,
					Uid:     actor.GetMetadata().GetUid(),
					Version: actor.GetMetadata().GetVersion(),
				},
			}}
			if diff := cmp.Diff(want, control.calls, protocmp.Transform()); diff != "" {
				t.Errorf("suspend calls mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// A request names the activation it was decided under. A different current
// activation refuses it before anything is suspended; an empty one on either
// side skips the check, so an older worker or an older activation still works.
func TestRequestActorSuspend_ActivationGuard(t *testing.T) {
	tests := []struct {
		name      string
		stored    string
		requested string
		want      codes.Code
	}{
		{name: "same activation", stored: activationA, requested: activationA, want: codes.OK},
		{name: "different activation", stored: activationA, requested: activationB, want: codes.FailedPrecondition},
		{name: "request without activation", stored: activationA, requested: "", want: codes.OK},
		{name: "actor without activation", stored: "", requested: activationA, want: codes.OK},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, cleanup := storetest.SetupTestStore(t)
			defer cleanup()
			seedReportedWorker(t, st, testNode, &ateapi.WorkerResources{Actors: 1})
			actor := seedHostedActor(t, st, testWorkerName)
			if tc.stored != "" {
				actor = seedActivation(t, st, actor, tc.stored)
			}
			control := &fakeControl{resp: &ateapi.SuspendActorResponse{Actor: actor}}
			s := New(st, control, testAteletSPIFFEID, nil, "", nil, preview.NewForTest(t))

			req := suspendRequest(actor.GetMetadata().GetUid())
			req.ActivationUid = tc.requested
			_, err := s.RequestActorSuspend(ateletauthtest.ContextWith(ateletauthtest.CertOn(t, testNode)), req)
			if got := apierror.Code(err); got != tc.want {
				t.Fatalf("code = %v (err %v), want %v", got, err, tc.want)
			}
			if wantCalls := map[bool]int{true: 1, false: 0}[tc.want == codes.OK]; len(control.calls) != wantCalls {
				t.Errorf("suspend calls = %d, want %d", len(control.calls), wantCalls)
			}
		})
	}
}

// A resume that lands between this server's read and the workflow is caught by
// the workflow's uid and version preconditions, which come from that read: the
// workflow refuses with ABORTED. The worker retries ABORTED with the same
// activation, and the retry now meets the new activation: FailedPrecondition,
// which the worker does not retry, and nothing is suspended.
func TestRequestActorSuspend_ResumeBetweenReadAndWorkflow(t *testing.T) {
	ctx := context.Background()
	st, cleanup := storetest.SetupTestStore(t)
	defer cleanup()
	seedReportedWorker(t, st, testNode, &ateapi.WorkerResources{Actors: 1})
	actor := seedActivation(t, st, seedHostedActor(t, st, testWorkerName), activationA)
	control := &fakeControl{err: apierror.Aborted("Actor does not have version")}
	control.onSuspend = func() {
		// The resume: same worker, a new activation, a new version.
		if _, err := st.UpdateActor(ctx, resources.ActorRefFromActor(actor), store.PreconditionFrom(actor), func(a *ateapi.Actor) error {
			a.Status.WorkerAssignment.ActorActivationUid = activationB
			return nil
		}); err != nil {
			t.Fatalf("UpdateActor() failed: %v", err)
		}
		control.onSuspend = nil
	}
	s := New(st, control, testAteletSPIFFEID, nil, "", nil, preview.NewForTest(t))
	authed := ateletauthtest.ContextWith(ateletauthtest.CertOn(t, testNode))
	req := suspendRequest(actor.GetMetadata().GetUid())
	req.ActivationUid = activationA

	_, err := s.RequestActorSuspend(authed, req)
	if got := apierror.Code(err); got != codes.Aborted {
		t.Fatalf("first attempt: code = %v (err %v), want Aborted", got, err)
	}
	if got, want := control.calls[0].GetOptions().GetVersion(), actor.GetMetadata().GetVersion(); got != want {
		t.Errorf("workflow precondition version = %d, want the read's %d", got, want)
	}
	_, err = s.RequestActorSuspend(authed, req)
	if got := apierror.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("retry: code = %v (err %v), want FailedPrecondition", got, err)
	}
	if len(control.calls) != 1 {
		t.Errorf("suspend calls = %d, want only the first attempt's", len(control.calls))
	}
}

// Mode is bounded like Control.SuspendActor's.
func TestRequestActorSuspend_ModeOutOfRange(t *testing.T) {
	st, cleanup := storetest.SetupTestStore(t)
	defer cleanup()
	seedReportedWorker(t, st, testNode, &ateapi.WorkerResources{Actors: 1})
	actor := seedHostedActor(t, st, testWorkerName)
	control := &fakeControl{}
	s := New(st, control, testAteletSPIFFEID, nil, "", nil, preview.NewForTest(t))
	req := suspendRequest(actor.GetMetadata().GetUid())
	req.Options = &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode(3)}
	_, err := s.RequestActorSuspend(ateletauthtest.ContextWith(ateletauthtest.CertOn(t, testNode)), req)
	if got := apierror.Code(err); got != codes.InvalidArgument {
		t.Fatalf("code = %v (err %v), want InvalidArgument", got, err)
	}
	if len(control.calls) != 0 {
		t.Errorf("an invalid request reached the suspend: %v", control.calls)
	}
}
