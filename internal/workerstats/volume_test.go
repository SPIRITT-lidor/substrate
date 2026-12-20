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
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/actorevent"
	"go.ate.dev/substrate/internal/ateattr"
)

const testVolumesDir = "/var/lib/atelet/actors/uid-1/volumes"

// testMountInfo has two volumes of the actor, one with an escaped space, a
// mount below one of them, and mounts elsewhere.
var testMountInfo = strings.Join([]string{
	"22 1 0:21 / /proc rw,nosuid shared:5 - proc proc rw",
	"40 30 0:40 / " + testVolumesDir + "/home rw,relatime shared:20 - nfs 10.0.0.2:/share1 rw,vers=3",
	"41 30 0:41 / " + testVolumesDir + "/my\\040data rw,relatime - nfs4 10.0.0.3:/share\\0402 rw",
	"42 40 0:42 / " + testVolumesDir + "/home/nested rw - tmpfs tmpfs rw",
	"43 30 0:43 / /var/lib/atelet/actors/uid-2/volumes/home rw - nfs 10.0.0.4:/other rw",
}, "\n") + "\n"

func testReader(mountinfo string, statfs func(string) (uint64, uint64, error)) *VolumeReader {
	r := NewVolumeReader()
	r.mountInfo = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(mountinfo)), nil }
	r.statfs = statfs
	r.now = func() time.Time { return time.Unix(1700, 0) }
	return r
}

func TestParseMountInfoLine(t *testing.T) {
	t.Parallel()
	tests := []struct {
		line          string
		point, source string
		ok            bool
	}{
		{"36 35 98:0 /mnt1 /mnt2 rw,noatime master:1 - ext3 /dev/root rw", "/mnt2", "/dev/root", true},
		{"36 35 98:0 / /a\\040b rw - nfs h:/x\\134y rw", "/a b", "h:/x\\y", true},
		{"36 35 98:0 / /mnt rw shared:1 master:2 - nfs4 h:/e rw", "/mnt", "h:/e", true},
		{"36 35 98:0 / /mnt rw no-separator nfs h:/e rw", "", "", false},
		{"short line", "", "", false},
	}
	for _, tt := range tests {
		point, source, ok := parseMountInfoLine(tt.line)
		if point != tt.point || source != tt.source || ok != tt.ok {
			t.Errorf("parseMountInfoLine(%q) = %q, %q, %v; want %q, %q, %v", tt.line, point, source, ok, tt.point, tt.source, tt.ok)
		}
	}
}

func TestReadVolumesStatsEachMountUnderDir(t *testing.T) {
	t.Parallel()
	var statted []string
	r := testReader(testMountInfo, func(path string) (uint64, uint64, error) {
		statted = append(statted, path)
		return 8 << 30, 10 << 30, nil
	})
	got := r.Read(context.Background(), testVolumesDir+"/")
	want := []VolumeSample{
		{Name: "home", Source: "10.0.0.2:/share1", UsedBytes: 8 << 30, CapacityBytes: 10 << 30, ObservedAt: time.Unix(1700, 0)},
		{Name: "my data", Source: "10.0.0.3:/share 2", UsedBytes: 8 << 30, CapacityBytes: 10 << 30, ObservedAt: time.Unix(1700, 0)},
	}
	if !slices.Equal(got, want) {
		t.Errorf("Read() = %+v, want %+v", got, want)
	}
	slices.Sort(statted)
	if wantPaths := []string{testVolumesDir + "/home", testVolumesDir + "/my data"}; !slices.Equal(statted, wantPaths) {
		t.Errorf("statfs ran on %v, want %v", statted, wantPaths)
	}
}

func TestReadVolumesSkipsFailures(t *testing.T) {
	t.Parallel()
	r := testReader(testMountInfo, func(path string) (uint64, uint64, error) {
		if strings.HasSuffix(path, "/home") {
			return 0, 0, errors.New("stale file handle")
		}
		return 1, 2, nil
	})
	got := r.Read(context.Background(), testVolumesDir)
	if len(got) != 1 || got[0].Name != "my data" {
		t.Errorf("Read() = %+v, want only the readable volume", got)
	}

	r.mountInfo = func() (io.ReadCloser, error) { return nil, errors.New("no proc") }
	if got := r.Read(context.Background(), testVolumesDir); got != nil {
		t.Errorf("Read() without a mount table = %+v, want nil", got)
	}
	if got := r.Read(context.Background(), ""); got != nil {
		t.Errorf("Read(\"\") = %+v, want nil", got)
	}
}

// A statfs that hangs, as on an unreachable NFS server, costs one timeout and
// one goroutine: later reads skip the path until it returns.
func TestReadVolumesBoundsAHungStatfs(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	calls := 0
	r := testReader(testMountInfo, func(path string) (uint64, uint64, error) {
		if strings.HasSuffix(path, "/home") {
			calls++
			<-release
		}
		return 1, 2, nil
	})
	r.timeout = 10 * time.Millisecond
	for range 3 {
		got := r.Read(context.Background(), testVolumesDir)
		if len(got) != 1 || got[0].Name != "my data" {
			t.Fatalf("Read() = %+v, want only the volume that answers", got)
		}
	}
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.Lock()
		busy := r.inflight[testVolumesDir+"/home"]
		r.mu.Unlock()
		if !busy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the hung statfs never cleared")
		}
		time.Sleep(time.Millisecond)
	}
	if calls != 1 {
		t.Errorf("statfs ran %d times on the hung path, want 1", calls)
	}
	if got := r.Read(context.Background(), testVolumesDir); len(got) != 2 {
		t.Errorf("Read() after the mount recovered = %+v, want both volumes", got)
	}
}

func TestStatfsUsage(t *testing.T) {
	t.Parallel()
	tests := []struct {
		blocks, free, frsize, bsize uint64
		used, capacity              uint64
	}{
		{blocks: 100, free: 20, frsize: 4096, bsize: 1 << 20, used: 80 * 4096, capacity: 100 * 4096},
		{blocks: 100, free: 20, frsize: 0, bsize: 512, used: 80 * 512, capacity: 100 * 512},
		{blocks: 10, free: 11, frsize: 1, bsize: 1, used: 0, capacity: 10},
	}
	for _, tt := range tests {
		used, capacity, err := statfsUsage(tt.blocks, tt.free, tt.frsize, tt.bsize)
		if err != nil || used != tt.used || capacity != tt.capacity {
			t.Errorf("statfsUsage(%+v) = %d, %d, %v; want %d, %d", tt, used, capacity, err, tt.used, tt.capacity)
		}
	}
}

func TestStatfsBytesReadsARealFileSystem(t *testing.T) {
	t.Parallel()
	used, capacity, err := statfsBytes(t.TempDir())
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip("statfs is Linux only")
	}
	if err != nil || capacity == 0 || used > capacity {
		t.Errorf("statfsBytes() = %d, %d, %v; want 0 <= used <= capacity > 0", used, capacity, err)
	}
}

func testVolume() VolumeSample {
	return VolumeSample{Name: "home", Source: "10.0.0.2:/share1", UsedBytes: 8 << 30, CapacityBytes: 10 << 30, ObservedAt: time.Unix(1700, 0)}
}

func TestVolumeUsageAttrsMatchTheEvent(t *testing.T) {
	t.Parallel()
	got := attrMap(VolumeUsageAttrs(testPool, ateattr.StatsKindPeriodic, measuredSample(), testVolume()))
	ev := actorevent.VolumeUsageSampled
	for _, k := range ev.Keys {
		if _, ok := got[k]; !ok {
			t.Errorf("required key %q is missing", k)
		}
	}
	if len(got) != len(ev.Keys) {
		t.Errorf("wrote %d keys, %s declares %d", len(got), ev.Name, len(ev.Keys))
	}
	checks := map[string]string{
		string(ateattr.ActorUIDKey):            "uid-1",
		string(ateattr.StatsKindKey):           ateattr.StatsKindPeriodic,
		string(ateattr.VolumeNameKey):          "home",
		string(ateattr.VolumeSourceKey):        "10.0.0.2:/share1",
		string(ateattr.StatsVolumeUsedKey):     "8589934592",
		string(ateattr.StatsVolumeCapacityKey): "10737418240",
		string(ateattr.ActorEpochKey):          "1699999990000000000",
	}
	for k, want := range checks {
		if v := got[k].String(); v != want {
			t.Errorf("%s = %q, want %q", k, v, want)
		}
	}
}

func TestEmitVolumesWritesOneRecordPerVolume(t *testing.T) {
	t.Parallel()
	e, rec := newTestEmitter()
	second := testVolume()
	second.Name = "data"
	second.ObservedAt = time.Unix(1701, 0)
	e.EmitVolumes(context.Background(), ateattr.StatsKindPeriodic, measuredSample(), []VolumeSample{testVolume(), second})
	if rec.len() != 2 {
		t.Fatalf("wrote %d records, want 2", rec.len())
	}
	for i, at := range []time.Time{time.Unix(1700, 0), time.Unix(1701, 0)} {
		if r := rec.records[i]; r.Message != actorevent.VolumeUsageSampled.Body || !r.Time.Equal(at) {
			t.Errorf("record %d = %q at %v, want %q at %v", i, r.Message, r.Time, actorevent.VolumeUsageSampled.Body, at)
		}
	}

	var nilEmitter *UsageEmitter
	nilEmitter.EmitVolumes(context.Background(), ateattr.StatsKindPeriodic, measuredSample(), []VolumeSample{testVolume()})
}
