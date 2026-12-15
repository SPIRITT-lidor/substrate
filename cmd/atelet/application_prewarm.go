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

// SPIRITT: application image preload and worker admission gating.
//
// One operator-named SandboxConfig carries a trusted list of digest-pinned
// application images in an annotation. This atelet pulls and pins them, and
// refuses RegisterWorker until they are on the node, so no actor ever lands on
// a node that still has to pull its multi-GB workspace image. Self-contained:
// it watches that one SandboxConfig itself and does not depend on upstream's
// runtime prewarmer, which v0.6.0 reworked (#2741).

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/spf13/pflag"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/imagecache"
	informersv1 "go.ate.dev/substrate/pkg/client/informers/externalversions/ate/v1"
	listersv1 "go.ate.dev/substrate/pkg/client/listers/ate/v1"
)

const preloadAnnotation = "spiritt.io/preload-images"
const preloadStatusAnnotation = "spiritt.io/preload-ready"
const preloadTTL = 15 * time.Minute

// preloadRenewInterval re-pins well inside preloadTTL, also after a failure.
const preloadRenewInterval = time.Minute

var preloadSandboxConfig = pflag.String("preload-sandbox-config", "", "SandboxConfig carrying the trusted application image list; empty disables application preload and worker admission gating")

type applicationPreloadStatus struct {
	ConfigUID string    `json:"configUID"`
	Revision  string    `json:"revision"`
	Images    []string  `json:"images"`
	Expires   time.Time `json:"expires"`
}

type applicationPreloader struct {
	config string
	images *imagecache.Store
	lister listersv1.SandboxConfigLister
	queue  workqueue.TypedRateLimitingInterface[string]
	report func(context.Context, applicationPreloadStatus) error

	mu     sync.RWMutex
	status applicationPreloadStatus
}

func preloadImages(cfg *atev1.SandboxConfig) ([]string, string, error) {
	raw := cfg.Annotations[preloadAnnotation]
	var images []string
	if err := json.Unmarshal([]byte(raw), &images); err != nil {
		return nil, "", err
	}
	if len(images) == 0 || len(images) > 12 {
		return nil, "", fmt.Errorf("preload requires 1..12 digest references")
	}
	for _, ref := range images {
		if _, err := name.NewDigest(ref, name.StrictValidation); err != nil {
			return nil, "", err
		}
	}
	sum := sha256.Sum256([]byte(raw))
	return images, hex.EncodeToString(sum[:]), nil
}

func newApplicationPreloader(config string, images *imagecache.Store, lister listersv1.SandboxConfigLister, report func(context.Context, applicationPreloadStatus) error) *applicationPreloader {
	return &applicationPreloader{
		config: config,
		images: images,
		lister: lister,
		report: report,
		queue: workqueue.NewTypedRateLimitingQueue(
			workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, preloadRenewInterval)),
	}
}

// startApplicationPreload returns nil when no SandboxConfig is named: then
// applicationsReady admits every worker, as stock Substrate does.
func startApplicationPreload(ctx context.Context, configs informersv1.SandboxConfigInformer, images *imagecache.Store, report func(context.Context, applicationPreloadStatus) error) (*applicationPreloader, error) {
	if *preloadSandboxConfig == "" {
		return nil, nil
	}
	p := newApplicationPreloader(*preloadSandboxConfig, images, configs.Lister(), report)
	enqueue := func(obj any) {
		if cfg, ok := obj.(*atev1.SandboxConfig); ok && cfg.Name == p.config {
			p.queue.Add(cfg.Name)
		}
	}
	if _, err := configs.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueue,
		UpdateFunc: func(_, obj any) { enqueue(obj) },
	}); err != nil {
		return nil, fmt.Errorf("while registering application preload handler: %w", err)
	}
	go func() {
		<-ctx.Done()
		p.queue.ShutDown()
	}()
	go func() {
		for {
			item, shutdown := p.queue.Get()
			if shutdown {
				return
			}
			p.process(ctx, item)
			p.queue.Done(item)
		}
	}()
	slog.InfoContext(ctx, "Application image preload started", slog.String("sandboxConfig", p.config))
	return p, nil
}

// process pins every listed image and records readiness. It always queues the
// next renewal, also after an error, so an outage never strands the node.
func (p *applicationPreloader) process(ctx context.Context, item string) {
	if err := p.preload(ctx); err != nil {
		slog.WarnContext(ctx, "Application image preload failed; retrying", slog.String("sandboxConfig", item), slog.Any("err", err))
		p.queue.AddRateLimited(item)
		return
	}
	p.queue.Forget(item)
	p.queue.AddAfter(item, preloadRenewInterval)
}

func (p *applicationPreloader) preload(ctx context.Context) error {
	cfg, err := p.lister.Get(p.config)
	if err != nil {
		return err
	}
	images, revision, err := preloadImages(cfg)
	if err != nil {
		return err
	}
	started := time.Now()
	for _, ref := range images {
		if err := p.images.PreloadImage(ctx, ref, preloadTTL); err != nil {
			return err
		}
	}
	// Conservative expiry: every image pin lives at least until this point.
	ready := applicationPreloadStatus{string(cfg.UID), revision, images, started.Add(preloadTTL)}
	if !ready.Expires.After(time.Now()) {
		return fmt.Errorf("preload exceeded its lease")
	}
	if p.report != nil {
		if err := p.report(ctx, ready); err != nil {
			return err
		}
	}
	p.mu.Lock()
	p.status = ready
	p.mu.Unlock()
	return nil
}

// applicationsReady gates RegisterWorker: the named config's current image list
// is pinned on this node under an unexpired lease.
func (p *applicationPreloader) applicationsReady() bool {
	if *preloadSandboxConfig == "" {
		return true
	}
	if p == nil {
		return false
	}
	cfg, err := p.lister.Get(p.config)
	if err != nil {
		return false
	}
	_, revision, err := preloadImages(cfg)
	if err != nil {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.status.ConfigUID == string(cfg.UID) && p.status.Revision == revision && p.status.Expires.After(time.Now())
}

func preloadReporter(client kubernetes.Interface) func(context.Context, applicationPreloadStatus) error {
	return func(ctx context.Context, ready applicationPreloadStatus) error {
		value, err := json.Marshal(ready)
		if err != nil {
			return err
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
			"uid":         os.Getenv("POD_UID"),
			"annotations": map[string]string{preloadStatusAnnotation: string(value)},
		}})
		if err != nil {
			return err
		}
		_, err = client.CoreV1().Pods(os.Getenv("POD_NAMESPACE")).Patch(ctx, os.Getenv("POD_NAME"), types.MergePatchType, patch, metav1.PatchOptions{})
		return err
	}
}
