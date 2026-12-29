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

package main

import (
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

// blockingSuspendService answers RequestActorSuspend only once released, and
// records whether the context it was called with ended first.
type blockingSuspendService struct {
	ateapi.WorkerServiceClient

	called   chan struct{}
	release  chan struct{}
	canceled chan bool
}

func (s *blockingSuspendService) RequestActorSuspend(ctx context.Context, _ *ateapi.RequestActorSuspendRequest, _ ...grpc.CallOption) (*ateapi.RequestActorSuspendResponse, error) {
	close(s.called)
	<-s.release
	s.canceled <- ctx.Err() != nil
	return &ateapi.RequestActorSuspendResponse{}, nil
}

// The worker's options and activation reach the control plane; a request
// without them forwards none.
func TestRequestActorSuspendForwardsOptionsAndActivation(t *testing.T) {
	const actorUID = "01234567-89ab-cdef-0123-456789abcdef"
	const activationUID = "89abcdef-0123-4567-89ab-cdef01234567"
	tests := []struct {
		name string
		in   *ateletpb.RequestActorSuspendRequest
		want *ateapi.RequestActorSuspendRequest
	}{{
		name: "synchronous with activation",
		in: &ateletpb.RequestActorSuspendRequest{
			ActorAtespace: "team-a", ActorName: "actor-1", ActorUid: actorUID,
			Options:       &ateletpb.SuspendOptions{Mode: ateletpb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
			ActivationUid: activationUID,
		},
		want: &ateapi.RequestActorSuspendRequest{
			Worker: &ateapi.ObjectRef{Name: "pod-a"}, Actor: &ateapi.ObjectRef{Atespace: "team-a", Name: "actor-1"}, ActorUid: actorUID,
			Options:       &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
			ActivationUid: activationUID,
		},
	}, {
		name: "asynchronous",
		in: &ateletpb.RequestActorSuspendRequest{
			ActorAtespace: "team-a", ActorName: "actor-1", ActorUid: actorUID,
			Options: &ateletpb.SuspendOptions{Mode: ateletpb.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		},
		want: &ateapi.RequestActorSuspendRequest{
			Worker: &ateapi.ObjectRef{Name: "pod-a"}, Actor: &ateapi.ObjectRef{Atespace: "team-a", Name: "actor-1"}, ActorUid: actorUID,
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		},
	}, {
		name: "nil options stay nil",
		in:   &ateletpb.RequestActorSuspendRequest{ActorAtespace: "team-a", ActorName: "actor-1", ActorUid: actorUID},
		want: &ateapi.RequestActorSuspendRequest{
			Worker: &ateapi.ObjectRef{Name: "pod-a"}, Actor: &ateapi.ObjectRef{Atespace: "team-a", Name: "actor-1"}, ActorUid: actorUID,
		},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			workers := &fakeSuspendService{}
			svc := &workerSupportServer{workers: workers}
			if _, err := svc.RequestActorSuspend(workerContext(t, "pod-a"), tc.in); err != nil {
				t.Fatalf("RequestActorSuspend() failed: %v", err)
			}
			if diff := cmp.Diff([]*ateapi.RequestActorSuspendRequest{tc.want}, workers.got, protocmp.Transform()); diff != "" {
				t.Errorf("forwarded request mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRequestActorSuspendRefusesBadOptions(t *testing.T) {
	for name, in := range map[string]*ateletpb.RequestActorSuspendRequest{
		"mode out of range": {ActorAtespace: "team-a", ActorName: "actor-1", ActorUid: "01234567-89ab-cdef-0123-456789abcdef",
			Options: &ateletpb.SuspendOptions{Mode: ateletpb.DurabilityMode(3)}},
		"activation not a uuid": {ActorAtespace: "team-a", ActorName: "actor-1", ActorUid: "01234567-89ab-cdef-0123-456789abcdef",
			ActivationUid: "not-a-uuid"},
	} {
		t.Run(name, func(t *testing.T) {
			workers := &fakeSuspendService{}
			svc := &workerSupportServer{workers: workers}
			_, err := svc.RequestActorSuspend(workerContext(t, "pod-a"), in)
			if got := status.Code(err); got != codes.InvalidArgument {
				t.Errorf("code = %v (err %v), want InvalidArgument", got, err)
			}
			if len(workers.got) != 0 {
				t.Errorf("invalid request was forwarded: %v", workers.got)
			}
		})
	}
}

// A worker that goes away while it waits must not cancel the control plane's
// suspend: the workflow may already have marked the actor SUSPENDING.
func TestRequestActorSuspendOutlivesTheCaller(t *testing.T) {
	workers := &blockingSuspendService{called: make(chan struct{}), release: make(chan struct{}), canceled: make(chan bool, 1)}
	svc := &workerSupportServer{workers: workers}
	ctx, cancel := context.WithCancel(workerContext(t, "pod-a"))
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = svc.RequestActorSuspend(ctx, &ateletpb.RequestActorSuspendRequest{
			ActorAtespace: "team-a", ActorName: "actor-1", ActorUid: "01234567-89ab-cdef-0123-456789abcdef",
			Options: &ateletpb.SuspendOptions{Mode: ateletpb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
		})
	}()
	<-workers.called
	cancel()
	close(workers.release)
	if <-workers.canceled {
		t.Error("the caller's cancel reached the control plane call")
	}
	<-done
}
