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
)

// SPIRITT: the CPU features every gVisor sandbox is cold-started with
// (ateworker-gvisor portable-cpu.patch), and the features atelet advertises for
// its workers (PortableCPUFeatures). Shared so the two can never drift: a
// worker that advertised a feature its sandboxes cannot see would stamp it on
// every snapshot and tie the snapshot to hosts that have it again.
//
// gVisor FeatureFromString names, except tsc_deadline_timer. Derived from
// pkg/cpuid/features_amd64.go allFeatures at runsc release-20261012.0-139-
// g73eaa38549eb (gVisor nightly 2026-10-17, the gvisor-default v4 asset of
// v0.6.0); 174 of its 175 names. Adds avx512_bf16 and avx_vnni to the
// release-20261005 list.
// C3 hosts can differ in this APIC timer feature even within one machine type.
// gVisor intersects this list with the host: it never enables unsupported bits.
// Keep this list aligned with the pinned runsc version, including its spelling
// of clfushopt. Other CPU incompatibilities must still fail strict restore.
const PortableCPUFeatureNames = "3dnow,3dnowext,3dnowprefetch,abm,acpi,ad_mask_extn,adx,aes,amx_bf16,amx_int8,amx_tile,apic," +
	"arch_capabilities,arch_lbr,avx,avx2,avx512_4fmaps,avx512_4vnniw,avx512_bf16,avx512_bitalg,avx512_fp16,avx512_vbmi2,avx512_vnni,avx512_vp2intersect," +
	"avx512_vpopcntdq,avx512bw,avx512cd,avx512dq,avx512er,avx512f,avx512pf,avx512vbmi,avx512vl,avx_vnni,bmi1,bmi2," +
	"bpext,cet_ss,cid,cldemote,clflush,clfushopt,clwb,cmov,cmp_legacy,core_capabilities,cqm,cr8_legacy," +
	"cx16,cx8,dca,de,ds_cpl,dtes64,dts,erms,est,extapic,f16c,fdp_excptn_only," +
	"flush_l1d,fma,fma4,fpcsds,fpu,fsgsbase,fsrm,fxsr,fxsr_opt,gfni,hle,ht," +
	"hybrid_cpu,hypervisor,ia64,ibs,ibt,intel_stibp,invpcid,ipt,la57,lahf_lm,lm,lwp," +
	"mca,mce,md_clear,misalignsse,mmx,mmxext,monitor,movbe,movdir64b,movdiri,mpx,msr," +
	"mtrr,mwaitx,nx,ospke,osvw,osxsave,pae,pat,pbe,pcid,pclmulqdq,pconfig," +
	"pdcm,pdpe1gb,perfctr_core,perfctr_llc,perfctr_nb,pge,pku,pn,pni,popcnt,prefetchwt1,pse," +
	"pse36,ptsc,rdpid,rdrand,rdseed,rdt_a,rdtscp,rtm,rtm_always_abort,sdbg,sep,serialize," +
	"sha_ni,skinit,smap,smep,smx,spec_ctrl,spec_ctrl_ssbd,srbds_ctrl,ss,sse,sse2,sse4_1," +
	"sse4_2,sse4a,ssse3,svm,syscall,tbm,tce,tm,tm2,tme,topoext,tsc," +
	"tsc_adjust,tsx_force_abort,tsxldtrk,umip,vaes,vme,vmx,vpclmulqdq,waitpkg,wdt,x2apic,xgetbv1," +
	"xop,xsave,xsavec,xsaveopt,xsaves,xtpr"

// PortableCPUFeatures is what a worker's sandboxes see on a host with the
// given features: their intersection with PortableCPUFeatureNames, in host
// order. Unchanged off amd64, where the worker sets no CPU policy.
func PortableCPUFeatures(arch string, host []string) []string {
	if arch != "amd64" {
		return slices.Clone(host)
	}
	allowed := strings.Split(PortableCPUFeatureNames, ",")
	return slices.DeleteFunc(slices.Clone(host), func(n string) bool { return !slices.Contains(allowed, n) })
}
