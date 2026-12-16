# Platform slice on kind (#5572)

`platform-kind-accept` and `platform-kind-forward` run spiritt-platform's own
Substrate client against Substrate built from this commit, on the hosted kind
lane (`saas-linux-large-amd64`, privileged DinD).

## What runs

| Part | Source | Real or stub |
| --- | --- | --- |
| Substrate | this commit, `ate-setup --kind deploy ate-system`, gates `ExternalVolumes,PerTemplateSnapshotLocation` (TEST's) | real |
| CSI | `ate-setup --kind setup csi nfs` (in-cluster NFS server, csi-driver-nfs) | real driver, dev NFS server instead of Filestore |
| Platform client | `spiritt_platform.substrate.ate_client` and `integrations.functions.version_template` at `PLATFORM_SHA` (default `f2c1df7e`, TEST image `adca1673`) | real code, run from the job, not from the image |
| Transport | port-forward to `svc/api`, live ClusterTrustBundle, minted token for `ate-system/ate-client` | stub for the substrate-service Control proxy (both hold Substrate's global owner) |
| ExternalVolumeClass source | copy of kind's `csi-nfs` class under the scope name | stub for `integrations.storage.scope_volume_class` |
| Actor image | kind's counter demo image, workerSelector `workload=counter`, default snapshot location | stub for the workspace image and GCS snapshots |

Not covered: platform API, Keycloak login, Postgres, OpenFGA authz in the
platform, router wake, command jobs (`durable_command`), MR previews. Those need
the platform image and chart from GAR, which this project cannot read.

## Checks (`ci/platform_accept.py`)

`fresh`: capability probe, ExternalVolumeClass ensure, template with
ExternalVolumeClass, actor create with external volumes, sync suspend, resume,
same uid and externalVolumes, delete. `seed`/`carry`: the same actor across the
rc.1 -> branch upgrade (forward lane only). Results: `_artifacts/platform-accept-*.{json,xml}`,
diagnostics under `_artifacts/diag/`.

## Trigger wiring (proposal)

1. **Substrate change -> lane.** Any push to this branch runs both jobs. To run
   it on Substrate issue MRs, merge this CI commit into the issue branches as
   was done for `5cdcafc5`, and add the MR rule to `platform-kind-accept`. The
   job builds Substrate images itself (control-plane phase), so no separate
   image build stage is needed.
2. **Platform change -> lane.** In spiritt-platform, a bridge job on MRs that
   change `spiritt_platform/substrate/**`, `spiritt_platform/integrations/functions.py`
   or `substrate-service/**`:

   ```yaml
   substrate-kind:
     stage: test
     rules:
       - if: $CI_PIPELINE_SOURCE == "merge_request_event"
         changes: [spiritt_platform/substrate/**/*, spiritt_platform/integrations/functions.py, substrate-service/**/*]
     variables:
       PLATFORM_SHA: $CI_COMMIT_SHA
     trigger:
       project: spiritt/tenants/spiritt/substrate
       branch: 5572-platform-kind   # pins the Substrate source under test
       strategy: depend
   ```

   The downstream pipeline source is `pipeline`; this project's workflow already
   admits it. Narrow it to `$PLATFORM_SHA =~ /^[0-9a-f]{40}$/` before wiring.
   Set `PLATFORM_FORWARD: "true"` to add the rc.1 forward job.
3. **Platform image instead of source.** To run the platform image (API,
   substrate-service) in kind, this project needs a GAR reader identity
   (devops-tools `spiritt-platform-preview-gar` pattern, pinned to project ID
   90366514). Until then the lane tests the client code, not the image.
