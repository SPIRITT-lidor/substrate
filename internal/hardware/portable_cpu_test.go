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

package hardware

import (
	"slices"
	"strings"
	"testing"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
)

// Feature indices copied from upstream 890b7cde7^'s gVisor table, independently
// of the runtime mask. Check every original name so cold starts and advertised
// compatibility cannot silently drift when the portable list changes.
func TestPortableCPUFeatureMaskMatchesOriginalList(t *testing.T) {
	bits := map[string]int{
		"3dnow":               223,
		"3dnowext":            222,
		"3dnowprefetch":       168,
		"abm":                 165,
		"acpi":                54,
		"ad_mask_extn":        190,
		"adx":                 83,
		"aes":                 25,
		"amx_bf16":            246,
		"amx_int8":            249,
		"amx_tile":            248,
		"apic":                41,
		"arch_capabilities":   253,
		"arch_lbr":            243,
		"avx":                 28,
		"avx2":                69,
		"avx512_4fmaps":       227,
		"avx512_4vnniw":       226,
		"avx512_bf16":         261,
		"avx512_bitalg":       108,
		"avx512_fp16":         247,
		"avx512_vbmi2":        102,
		"avx512_vnni":         107,
		"avx512_vp2intersect": 232,
		"avx512_vpopcntdq":    110,
		"avx512bw":            94,
		"avx512cd":            92,
		"avx512dq":            81,
		"avx512er":            91,
		"avx512f":             80,
		"avx512pf":            90,
		"avx512vbmi":          97,
		"avx512vl":            95,
		"avx_vnni":            260,
		"bmi1":                67,
		"bmi2":                72,
		"bpext":               186,
		"cet_ss":              103,
		"cid":                 10,
		"cldemote":            121,
		"clflush":             51,
		"clfushopt":           87,
		"clwb":                88,
		"cmov":                47,
		"cmp_legacy":          161,
		"core_capabilities":   254,
		"cqm":                 76,
		"cr8_legacy":          164,
		"cx16":                13,
		"cx8":                 40,
		"dca":                 18,
		"de":                  34,
		"ds_cpl":              4,
		"dtes64":              2,
		"dts":                 53,
		"erms":                73,
		"est":                 7,
		"extapic":             163,
		"f16c":                29,
		"fdp_excptn_only":     70,
		"flush_l1d":           252,
		"fma":                 12,
		"fma4":                176,
		"fpcsds":              77,
		"fpu":                 32,
		"fsgsbase":            64,
		"fsrm":                228,
		"fxsr":                56,
		"fxsr_opt":            217,
		"gfni":                104,
		"hle":                 68,
		"ht":                  60,
		"hybrid_cpu":          239,
		"hypervisor":          31,
		"ia64":                62,
		"ibs":                 170,
		"ibt":                 244,
		"intel_stibp":         251,
		"invpcid":             74,
		"ipt":                 89,
		"la57":                112,
		"lahf_lm":             160,
		"lm":                  221,
		"lwp":                 175,
		"mca":                 46,
		"mce":                 39,
		"md_clear":            234,
		"misalignsse":         167,
		"mmx":                 55,
		"mmxext":              214,
		"monitor":             3,
		"movbe":               22,
		"movdir64b":           124,
		"movdiri":             123,
		"mpx":                 78,
		"msr":                 37,
		"mtrr":                44,
		"mwaitx":              189,
		"nx":                  212,
		"ospke":               100,
		"osvw":                169,
		"osxsave":             27,
		"pae":                 38,
		"pat":                 48,
		"pbe":                 63,
		"pcid":                17,
		"pclmulqdq":           1,
		"pconfig":             242,
		"pdcm":                15,
		"pdpe1gb":             218,
		"perfctr_core":        183,
		"perfctr_llc":         188,
		"perfctr_nb":          184,
		"pge":                 45,
		"pku":                 99,
		"pn":                  50,
		"pni":                 0,
		"popcnt":              23,
		"prefetchwt1":         96,
		"pse":                 35,
		"pse36":               49,
		"ptsc":                187,
		"rdpid":               118,
		"rdrand":              30,
		"rdseed":              82,
		"rdt_a":               79,
		"rdtscp":              219,
		"rtm":                 75,
		"rtm_always_abort":    235,
		"sdbg":                11,
		"sep":                 43,
		"serialize":           238,
		"sha_ni":              93,
		"skinit":              172,
		"smap":                84,
		"smep":                71,
		"smx":                 6,
		"spec_ctrl":           250,
		"spec_ctrl_ssbd":      255,
		"srbds_ctrl":          233,
		"ss":                  59,
		"sse":                 57,
		"sse2":                58,
		"sse4_1":              19,
		"sse4_2":              20,
		"sse4a":               166,
		"ssse3":               9,
		"svm":                 162,
		"syscall":             203,
		"tbm":                 181,
		"tce":                 177,
		"tm":                  61,
		"tm2":                 8,
		"tme":                 109,
		"topoext":             182,
		"tsc":                 36,
		"tsc_adjust":          65,
		"tsx_force_abort":     237,
		"tsxldtrk":            240,
		"umip":                98,
		"vaes":                105,
		"vme":                 33,
		"vmx":                 5,
		"vpclmulqdq":          106,
		"waitpkg":             101,
		"wdt":                 173,
		"x2apic":              21,
		"xgetbv1":             130,
		"xop":                 171,
		"xsave":               26,
		"xsavec":              129,
		"xsaveopt":            128,
		"xsaves":              131,
		"xtpr":                14,
	}
	var want featureMask
	names := strings.Split(PortableCPUFeatureNames, ",")
	if len(names) != len(bits) {
		t.Fatalf("portable list has %d names, want %d", len(names), len(bits))
	}
	for _, name := range names {
		bit, ok := bits[name]
		if !ok {
			t.Fatalf("portable list drifted: %q requires mask review", name)
		}
		want[bit/64] |= 1 << (bit % 64)
		delete(bits, name)
	}
	if len(bits) != 0 {
		t.Fatalf("portable list lost names: %v", bits)
	}
	if want.String() != portableCPUFeatureMask {
		t.Fatalf("portable mask = %s, want %s", portableCPUFeatureMask, want.String())
	}
	if slices.Contains(names, "tsc_deadline_timer") {
		t.Fatal("nonportable APIC timer exposed")
	}
}

func TestPortableCPUFeaturesLetSnapshotsMoveAcrossHosts(t *testing.T) {
	// pni (bit 0) is supported, tsc_deadline_timer (bit 24) is excluded,
	// and a future runsc feature at bit 300 is not in the original cold-start list.
	older := featureMask{1}
	newer := older
	newer[0] |= 1 << 24
	newer[300/64] |= 1 << (300 % 64)
	got, err := PortableCPUFeatureMask("amd64", newer.String())
	if err != nil || got != older.String() {
		t.Fatalf("portable mask = %q, %v, want %s", got, err, older.String())
	}
	worker, err := PortableCPUFeatureMask("amd64", older.String())
	if err != nil {
		t.Fatal(err)
	}
	compat := func(mask string) *ateapi.VersionedSandboxCompat {
		return &ateapi.VersionedSandboxCompat{SchemaVersion: SchemaVersionV1, Attributes: []*ateapi.AttributeEntry{{Key: AttrArchitecture, Value: "amd64"}, {Key: AttrCPUFeatures, Value: mask}}}
	}
	if !MatchesCompat(compat(worker), compat(got)) {
		t.Fatal("snapshot cannot restore on host without excluded features")
	}
	if MatchesCompat(compat(worker), compat(newer.String())) {
		t.Fatal("unlevelled snapshot unexpectedly restores on older host")
	}
	if MatchesCompat(compat("0"), compat(got)) {
		t.Fatal("required portable feature not enforced")
	}
	if arm, err := PortableCPUFeatureMask("arm64", newer.String()); err != nil || arm != newer.String() {
		t.Fatalf("arm64 changed: %s, %v", arm, err)
	}
	if empty, err := PortableCPUFeatureMask("amd64", "0"); err != nil || empty != "0" {
		t.Fatalf("empty set changed: %s, %v", empty, err)
	}
	for _, bad := range []string{"", "0x1", "01", "G"} {
		if _, err := PortableCPUFeatureMask("amd64", bad); err == nil {
			t.Errorf("invalid mask %q accepted", bad)
		}
	}
	host := []string{"pni", "tsc_deadline_timer"}
	if got := PortableCPUFeatures("amd64", host); !slices.Equal(got, []string{"pni"}) || len(host) != 2 {
		t.Fatalf("name policy changed: %v, %v", got, host)
	}
}
