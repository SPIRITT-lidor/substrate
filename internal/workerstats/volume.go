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

package workerstats

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"go.ate.dev/substrate/internal/actorevent"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
)

// VolumeSample is one reading of an external volume an actor mounts.
type VolumeSample struct {
	// Name is the name the ActorTemplate gave the volume: the mount point's
	// base name under the actor's external volumes directory.
	Name string
	// Source is the mount source the mount table gives, such as
	// server:/export for NFS.
	Source        string
	UsedBytes     uint64
	CapacityBytes uint64
	ObservedAt    time.Time
}

// statfsTimeout bounds one statfs. A network file system whose server does not
// answer blocks statfs for as long as the mount is hard, and the sweep must not
// wait on it.
const statfsTimeout = 5 * time.Second

// VolumeReader reads the external volumes mounted for an actor. A statfs that
// outlives its timeout is left to finish on its own, and the reader does not
// start another on the same path until it does, so a hung mount holds at most
// one goroutine.
type VolumeReader struct {
	// mountInfo opens the mount table. Tests replace it.
	mountInfo func() (io.ReadCloser, error)
	// statfs returns the used and total bytes of the file system at path.
	statfs  func(path string) (used, capacity uint64, err error)
	timeout time.Duration
	now     func() time.Time

	mu       sync.Mutex
	inflight map[string]bool
}

// NewVolumeReader reads /proc/self/mountinfo and statfs(2).
func NewVolumeReader() *VolumeReader {
	return &VolumeReader{
		mountInfo: func() (io.ReadCloser, error) { return os.Open("/proc/self/mountinfo") },
		statfs:    statfsBytes,
		timeout:   statfsTimeout,
		now:       time.Now,
		inflight:  map[string]bool{},
	}
}

var defaultVolumeReader = NewVolumeReader()

// ReadVolumes is VolumeReader.Read on the process-wide reader.
func ReadVolumes(ctx context.Context, dir string) []VolumeSample {
	return defaultVolumeReader.Read(ctx, dir)
}

// Read returns one sample per mount point directly under dir, sorted by name.
// A directory there that is not a mount point has no sample: statfs would
// report the file system that holds it. A volume that cannot be read is left
// out and logged at debug level; the next sweep tries again. An empty dir
// reads nothing.
func (r *VolumeReader) Read(ctx context.Context, dir string) []VolumeSample {
	if dir == "" {
		return nil
	}
	mounts, err := r.mountsUnder(filepath.Clean(dir))
	if err != nil {
		slog.DebugContext(ctx, "Failed to read the mount table for volume usage", slog.Any("err", err))
		return nil
	}
	samples := make([]VolumeSample, 0, len(mounts))
	for _, m := range mounts {
		used, capacity, err := r.statfsWithin(m.path)
		if err != nil {
			slog.DebugContext(ctx, "Failed to read volume usage", slog.String(string(ateattr.VolumeNameKey), filepath.Base(m.path)), slog.Any("err", err))
			continue
		}
		samples = append(samples, VolumeSample{
			Name:          filepath.Base(m.path),
			Source:        m.source,
			UsedBytes:     used,
			CapacityBytes: capacity,
			ObservedAt:    r.now(),
		})
	}
	slices.SortFunc(samples, func(a, b VolumeSample) int { return strings.Compare(a.Name, b.Name) })
	return samples
}

type mount struct {
	path   string
	source string
}

// mountsUnder lists the mounts whose mount point is a direct child of dir. The
// last entry for a mount point wins, as it is the one on top.
func (r *VolumeReader) mountsUnder(dir string) ([]mount, error) {
	f, err := r.mountInfo()
	if err != nil {
		return nil, err
	}
	defer f.Close()
	byPoint := map[string]string{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		point, source, ok := parseMountInfoLine(sc.Text())
		if !ok || filepath.Dir(point) != dir || point == dir {
			continue
		}
		byPoint[point] = source
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("while reading the mount table: %w", err)
	}
	mounts := make([]mount, 0, len(byPoint))
	for p, s := range byPoint {
		mounts = append(mounts, mount{path: p, source: s})
	}
	return mounts, nil
}

// parseMountInfoLine returns the mount point and the mount source of one line
// of proc_pid_mountinfo(5):
//
//	36 35 98:0 /mnt1 /mnt2 rw,noatime master:1 - ext3 /dev/root rw
//
// The optional fields end at the "-" separator; the source follows the file
// system type.
func parseMountInfoLine(line string) (point, source string, ok bool) {
	fields := strings.Fields(line)
	if len(fields) < 10 {
		return "", "", false
	}
	sep := slices.Index(fields[6:], "-")
	if sep < 0 || 6+sep+2 >= len(fields) {
		return "", "", false
	}
	return unescapeMountInfo(fields[4]), unescapeMountInfo(fields[6+sep+2]), true
}

// unescapeMountInfo undoes the octal escapes the kernel writes for space, tab,
// newline and backslash.
func unescapeMountInfo(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) && isOctal(s[i+1]) && isOctal(s[i+2]) && isOctal(s[i+3]) {
			b.WriteByte((s[i+1]-'0')<<6 | (s[i+2]-'0')<<3 | (s[i+3] - '0'))
			i += 3
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isOctal(c byte) bool { return c >= '0' && c <= '7' }

// statfsWithin runs statfs on path for at most the reader's timeout.
func (r *VolumeReader) statfsWithin(path string) (used, capacity uint64, err error) {
	r.mu.Lock()
	if r.inflight[path] {
		r.mu.Unlock()
		return 0, 0, fmt.Errorf("an earlier statfs of %s has not returned", path)
	}
	r.inflight[path] = true
	r.mu.Unlock()

	type result struct {
		used, capacity uint64
		err            error
	}
	done := make(chan result, 1)
	go func() {
		u, c, err := r.statfs(path)
		r.mu.Lock()
		delete(r.inflight, path)
		r.mu.Unlock()
		done <- result{u, c, err}
	}()
	t := time.NewTimer(r.timeout)
	defer t.Stop()
	select {
	case res := <-done:
		return res.used, res.capacity, res.err
	case <-t.C:
		return 0, 0, fmt.Errorf("statfs of %s did not return within %v", path, r.timeout)
	}
}

// EmitVolumes writes one ate.actor.volume_usage_sampled record per volume,
// attributed as s is and dated when each volume was read. kind is the kind of
// the usage record it goes beside. Unlike Read, it does not block, so a caller
// may run it under the activation's lock.
func (e *UsageEmitter) EmitVolumes(ctx context.Context, kind string, s *ateworkerpb.WorkloadStatsSample, volumes []VolumeSample) {
	if e == nil {
		return
	}
	for _, v := range volumes {
		e.events.LogAt(ctx, actorevent.VolumeUsageSampled, v.ObservedAt, VolumeUsageAttrs(e.pool, kind, s, v))
	}
}

// VolumeUsageAttrs is the attribute set of ate.actor.volume_usage_sampled for
// volume v of the actor s attributes.
func VolumeUsageAttrs(pool Pool, kind string, s *ateworkerpb.WorkloadStatsSample, v VolumeSample) []slog.Attr {
	return append(ateattr.ActorLogAttrs(resources.ActorAttribution{
		Ref:              resources.ActorRef{Atespace: s.GetAtespace(), Name: s.GetActorName()},
		UID:              s.GetActorUid(),
		TemplateAtespace: s.GetActorTemplateAtespace(),
		TemplateName:     s.GetActorTemplateName(),
	}),
		slog.String(string(ateattr.WorkerPoolNamespaceKey), pool.Namespace),
		slog.String(string(ateattr.WorkerPoolNameKey), pool.Name),
		slog.String(string(ateattr.SandboxClassKey), ateattr.NormalizeSandboxClass(s.GetSandboxClass())),
		slog.String(string(ateattr.StatsKindKey), kind),
		slog.Int64(string(ateattr.ActorEpochKey), s.GetEpochUnixNano()),
		slog.String(string(ateattr.VolumeNameKey), v.Name),
		slog.String(string(ateattr.VolumeSourceKey), v.Source),
		slog.Uint64(string(ateattr.StatsVolumeUsedKey), v.UsedBytes),
		slog.Uint64(string(ateattr.StatsVolumeCapacityKey), v.CapacityBytes),
	)
}

// statfsUsage turns statfs block counts into bytes. The fragment size is the
// unit of the counts; a file system that reports none counts in blocks.
func statfsUsage(blocks, free, frsize, bsize uint64) (used, capacity uint64, err error) {
	unit := frsize
	if unit == 0 {
		unit = bsize
	}
	if free > blocks {
		free = blocks
	}
	return (blocks - free) * unit, blocks * unit, nil
}
