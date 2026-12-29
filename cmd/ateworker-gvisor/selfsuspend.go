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
	"log/slog"
	"net/http"
	"time"

	"go.ate.dev/substrate/internal/ateworker/register"
	"go.ate.dev/substrate/internal/ateworker/selfsuspend"
	"go.ate.dev/substrate/internal/ateworker/suspend"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
)

// suspendRequester is the slice of suspend.Requester the service uses.
type suspendRequester interface {
	RequestSuspend(ctx context.Context, actor suspend.Actor, opts suspend.Options) error
}

var _ suspendRequester = (*suspend.Requester)(nil)

// selfSuspendCalls keeps main.go's imports as they are.
type selfSuspendCalls = *selfsuspend.Calls

// setUpSelfSuspend serves the self-suspend endpoint to every actor hosted from
// here on, if the worker can reach atelet as cfg says. Requests run on a
// context that lives as long as the process, never an activation's.
func (s *AteWorkerService) setUpSelfSuspend(ctx context.Context, cfg register.ReportConfig) {
	requester, err := suspend.NewRequester(suspend.Config{
		SocketPath:           cfg.SocketPath,
		CredentialBundlePath: cfg.CredentialBundlePath,
		TrustBundlePath:      cfg.TrustBundlePath,
		AteletSPIFFEID:       cfg.AteletSPIFFEID,
	})
	if err != nil {
		slog.ErrorContext(ctx, "Actors cannot suspend themselves", slog.Any("err", err))
		return
	}
	s.suspender = requester
	s.selfSuspends = selfsuspend.NewCalls(context.Background())
}

// selfSuspendHandler serves PUT $ATE_ENDPOINT/v1/suspend for one activation.
// Nil, which leaves the port closed, if the worker cannot reach atelet.
func (s *AteWorkerService) selfSuspendHandler(attribution resources.ActorAttribution, activationUID string) http.Handler {
	if s.suspender == nil || s.selfSuspends == nil {
		return nil
	}
	requester := s.suspender
	return selfsuspend.NewHandler(attribution.UID, activationUID, s.selfSuspends,
		func(ctx context.Context, activationUID string, mode ateletpb.DurabilityMode) error {
			return requester.RequestSuspend(ctx, suspend.Actor{
				Atespace:      attribution.Ref.Atespace,
				Name:          attribution.Ref.Name,
				UID:           attribution.UID,
				ActivationUID: activationUID,
			}, suspend.Options{Mode: mode})
		})
}

// waitSelfSuspends waits for the self-suspend requests still in flight, so a
// synchronous suspend an actor asked for at SIGTERM is not cut off by the
// worker exiting.
func (s *AteWorkerService) waitSelfSuspends(ctx context.Context, deadline time.Time) {
	if s.selfSuspends == nil {
		return
	}
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if !s.selfSuspends.Wait(waitCtx) {
		slog.ErrorContext(ctx, "Giving up waiting for self-suspend requests during graceful shutdown")
	}
}
