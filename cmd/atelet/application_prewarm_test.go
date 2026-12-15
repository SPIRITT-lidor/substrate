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

package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/imagecache"
	listersv1 "go.ate.dev/substrate/pkg/client/listers/ate/v1"
)

func TestApplicationPreloadReadinessTracksExactConfigAndExpiry(t *testing.T) {
	old := *preloadSandboxConfig
	*preloadSandboxConfig = "workspace-images"
	t.Cleanup(func() { *preloadSandboxConfig = old })

	host := imageVolumeTestRegistry(t)
	ref := pushTestImage(t, host+"/test/pi:latest", singleFileLayer(t, "etc/pi", "pi"))
	raw, _ := json.Marshal([]string{ref})
	cfg := &atev1.SandboxConfig{ObjectMeta: metav1.ObjectMeta{
		Name: *preloadSandboxConfig, UID: "config-1",
		Annotations: map[string]string{preloadAnnotation: string(raw)},
	}}
	index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	if err := index.Add(cfg); err != nil {
		t.Fatal(err)
	}
	store, err := imagecache.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var reported []applicationPreloadStatus
	p := newApplicationPreloader(cfg.Name, store, listersv1.NewSandboxConfigLister(index),
		func(_ context.Context, s applicationPreloadStatus) error { reported = append(reported, s); return nil })
	defer p.queue.ShutDown()

	if p.applicationsReady() {
		t.Fatal("cold node admitted")
	}
	p.process(context.Background(), cfg.Name)
	if !p.applicationsReady() {
		t.Fatal("prepared node refused")
	}
	if len(reported) != 1 || reported[0].Images[0] != ref {
		t.Fatalf("readiness not reported on the pod: %+v", reported)
	}
	// The renewal is queued even after success: the pins outlive any outage.
	if p.queue.Len() != 0 {
		t.Fatal("renewal must be delayed, not immediate")
	}

	changed := cfg.DeepCopy()
	changed.Annotations[preloadAnnotation] = "[]"
	if err := index.Update(changed); err != nil {
		t.Fatal(err)
	}
	if p.applicationsReady() {
		t.Fatal("stale readiness accepted for a changed image list")
	}
	if err := index.Update(cfg); err != nil {
		t.Fatal(err)
	}
	p.status.Expires = time.Now().Add(-time.Second)
	if p.applicationsReady() {
		t.Fatal("expired lease accepted")
	}
}

func TestApplicationPreloadFailureRetriesAndStaysClosed(t *testing.T) {
	old := *preloadSandboxConfig
	*preloadSandboxConfig = "workspace-images"
	t.Cleanup(func() { *preloadSandboxConfig = old })

	// A digest no registry serves: the pull fails.
	ref := "127.0.0.1:1/test/pi@sha256:" + strings.Repeat("ab", 32)
	raw, _ := json.Marshal([]string{ref})
	cfg := &atev1.SandboxConfig{ObjectMeta: metav1.ObjectMeta{
		Name: *preloadSandboxConfig, UID: "config-1",
		Annotations: map[string]string{preloadAnnotation: string(raw)},
	}}
	index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	if err := index.Add(cfg); err != nil {
		t.Fatal(err)
	}
	store, err := imagecache.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p := newApplicationPreloader(cfg.Name, store, listersv1.NewSandboxConfigLister(index), nil)
	defer p.queue.ShutDown()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p.process(ctx, cfg.Name)
	if p.queue.NumRequeues(cfg.Name) != 1 {
		t.Fatal("a failed preload must be retried")
	}
	if p.applicationsReady() {
		t.Fatal("a node whose preload failed must not admit workers")
	}
}

func TestApplicationPreloadDisabledAdmitsEveryWorker(t *testing.T) {
	old := *preloadSandboxConfig
	*preloadSandboxConfig = ""
	t.Cleanup(func() { *preloadSandboxConfig = old })
	var p *applicationPreloader
	if !p.applicationsReady() {
		t.Fatal("without a named config, admission is stock")
	}
}
