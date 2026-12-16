"""Platform-slice acceptance against a kind Substrate (#5572).

Drives Substrate only through spiritt-platform's own client code, pinned by
PLATFORM_SHA: ``spiritt_platform.substrate.ate_client`` (transport, token
minting, trust bundle, capability probe, ExternalVolumeClass admission) and
``spiritt_platform.integrations.functions.version_template`` (the template
composer every function and workspace version uses). The checks mirror the
Substrate half of ``gitlab-ci/p2-substrate-maintenance-accept.sh``
``probe_workspace``: actor with external volumes, synchronous suspend, resume,
same uid and same externalVolumes.

Modes:
  fresh  create template + actor, run, suspend, resume, compare, delete
  seed   create template + actor, run, suspend; keep it and save its identity
  carry  resume the seeded actor (after an upgrade) and compare with the seed

Writes one JSON result per check to $ARTIFACTS/platform-accept-<label>.json and
a JUnit file $ARTIFACTS/platform-accept-<label>.xml. Exits 1 on any failure.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
import traceback
from pathlib import Path
from xml.sax.saxutils import escape

from google.protobuf import json_format

from spiritt_platform.function_egress import FunctionSpec
from spiritt_platform.integrations import functions as fn
from spiritt_platform.substrate import ate_client as ac
from spiritt_platform.substrate import volumes
from spiritt_platform.substrate.vendor import ateapi_v1_pb2 as pb

ARTIFACTS = Path(os.environ.get("ARTIFACTS", "_artifacts"))
ATESPACE = "platform-accept"
SEED_FILE = ARTIFACTS / "platform-seed-actor.json"
RESULTS: list[dict] = []


def state_name(actor: pb.Actor) -> str:
    return pb.ActorState.Name(actor.status.state) if hasattr(pb, "ActorState") else str(actor.status.state)


async def check(name: str, coro):
    start = time.monotonic()
    try:
        detail = await coro
        RESULTS.append({"check": name, "ok": True, "seconds": round(time.monotonic() - start, 1), "detail": detail})
        print(f"PLATFORM_CHECK {name} ok seconds={time.monotonic() - start:.1f} detail={json.dumps(detail, default=str)}",
              flush=True)
        return detail
    except Exception as exc:  # noqa: BLE001 - report every failure as a check result
        RESULTS.append({"check": name, "ok": False, "seconds": round(time.monotonic() - start, 1),
                        "error": f"{type(exc).__name__}: {exc}", "trace": traceback.format_exc()})
        print(f"PLATFORM_CHECK {name} FAILED seconds={time.monotonic() - start:.1f} {type(exc).__name__}: {exc}",
              flush=True)
        raise


async def wait_state(client: ac.AteClient, name: str, wanted: set[str], seconds: int) -> pb.Actor:
    deadline = time.monotonic() + seconds
    while True:
        actor = await client.get_actor(ATESPACE, name)
        if actor is not None and state_name(actor) in wanted:
            return actor
        if time.monotonic() > deadline:
            raise TimeoutError(f"actor {name} state {state_name(actor) if actor else 'absent'}, want {sorted(wanted)}")
        await asyncio.sleep(3)


def actor_view(actor: pb.Actor) -> dict:
    return {"uid": actor.metadata.uid, "state": state_name(actor), "volumes": volumes.actor_volumes(actor)}


async def class_source(client: ac.AteClient, base: str):
    """The scope class builder the platform passes to AteClient: here a copy of the
    kind install's NFS class under the scope's name (stub for integrations.storage)."""
    template = await client.get_external_volume_class(base)
    if template is None:
        raise RuntimeError(f"kind install has no ExternalVolumeClass {base}")
    body = json_format.MessageToDict(template)

    async def source(_atespace: str, name: str) -> dict:
        return {"metadata": {"name": name}, "csi": body["csi"]}
    return source


async def compose_template(client: ac.AteClient, image: str) -> dict:
    caps = await client.server_capabilities(refresh=True)
    class_name = "platform-accept-nfs" if caps.external_volume_classes else os.environ.get(
        "PLATFORM_ACCEPT_STORAGE_CLASS", "csi-nfs")
    spec = FunctionSpec(command=["/ko-app/counter"], readiness_path="/readyz", cpu="1", memory="512Mi")
    settings = fn.VersionSettings(worker_selector=(("workload", "counter"),), snapshot_location="")
    body = fn.version_template(ATESPACE, "probe", spec, image, settings,
                               storage=fn.VersionStorage(class_name, "1Gi"), readiness_port=80)
    # Stub: kind keeps snapshots in Substrate's default location, not a GCS bucket.
    body["snapshotConfig"].pop("storageLocation", None)
    return body


async def counter_image(client: ac.AteClient) -> str:
    template = await client.get_actor_template("ate-demo-counter", "counter")
    if template is None:
        raise RuntimeError("counter demo template missing")
    return template.containers[0].image


async def run(mode: str, label: str) -> None:
    settings = ac.AteApiSettings.from_env(os.environ)
    client = ac.AteClient(settings)
    caps = await check("capability_probe", client.server_capabilities(refresh=True))
    if caps.external_volume_classes:
        client = ac.AteClient(settings, volume_classes=await check("volume_class_source", class_source(client, "csi-nfs")))
    await check("atespace", client.ensure_atespace(ATESPACE))
    if mode == "carry":
        seed = json.loads(SEED_FILE.read_text())
        name = seed["actor"]
        before = await check("carry_read", _read(client, name))
        resumed = await check("carry_resume", _resume(client, name))
        await check("carry_same_identity", _same(seed, resumed))
        await check("carry_suspend_again", _suspend(client, name))
        await check("carry_resume_again", _resume(client, name))
        await check("carry_delete", client.delete_actor(ATESPACE, name))
        del before
        return
    image = os.environ.get("PLATFORM_ACCEPT_IMAGE") or await check("counter_image", counter_image(client))
    print(f"PLATFORM_IMAGE {image}", flush=True)
    body = await check("compose_template", compose_template(client, image))
    template_name = body["metadata"]["name"]
    await check("template_with_volume_class", client.create_actor_template(body))
    name = f"probe--{label}"[:63].lower().replace(".", "-")
    created = await check("actor_create", _create(client, name, template_name))
    if not created["volumes"]:
        await check("actor_external_volumes", _fail("actor has no external volumes"))
    else:
        await check("actor_external_volumes", _ok(created["volumes"]))
    await check("actor_suspend", _suspend(client, name))
    if mode == "seed":
        SEED_FILE.write_text(json.dumps({"actor": name, **created}))
        return
    resumed = await check("actor_resume", _resume(client, name))
    await check("actor_same_identity", _same(created, resumed))
    await check("actor_delete", client.delete_actor(ATESPACE, name))


async def _ok(value):
    return value


async def _fail(message):
    raise AssertionError(message)


async def _read(client, name):
    actor = await client.get_actor(ATESPACE, name)
    if actor is None:
        raise AssertionError(f"seeded actor {name} is gone")
    return actor_view(actor)


async def _create(client, name, template):
    await client.create_actor(ATESPACE, name, template)
    actor = await client.get_actor(ATESPACE, name)
    if actor is not None and state_name(actor) not in ("ACTOR_STATE_RUNNING",):
        # CreateActor may leave a fresh actor unstarted; the platform resumes it.
        try:
            await client.resume_actor(ATESPACE, name)
        except ac.SubstrateApiError as exc:
            print(f"resume after create: {exc}", flush=True)
    return actor_view(await wait_state(client, name, {"ACTOR_STATE_RUNNING"}, 420))


async def _suspend(client, name):
    actor = await client.suspend_actor(ATESPACE, name)
    if state_name(actor) != "ACTOR_STATE_SUSPENDED":
        actor = await wait_state(client, name, {"ACTOR_STATE_SUSPENDED"}, 300)
    return actor_view(actor)


async def _resume(client, name):
    await client.resume_actor(ATESPACE, name)
    return actor_view(await wait_state(client, name, {"ACTOR_STATE_RUNNING"}, 420))


async def _same(old, new):
    if old["uid"] != new["uid"] or [list(v) for v in old["volumes"]] != [list(v) for v in new["volumes"]]:
        raise AssertionError(f"identity changed: before={old} after={new}")
    return new


def write_reports(label: str) -> None:
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    (ARTIFACTS / f"platform-accept-{label}.json").write_text(json.dumps(RESULTS, indent=2, default=str))
    cases = []
    for r in RESULTS:
        body = "" if r["ok"] else f'<failure message="{escape(r["error"], {chr(34): "&quot;"})}">{escape(r.get("trace", ""))}</failure>'
        cases.append(f'<testcase classname="platform-accept.{label}" name="{r["check"]}" time="{r["seconds"]}">{body}</testcase>')
    failures = sum(not r["ok"] for r in RESULTS)
    (ARTIFACTS / f"platform-accept-{label}.xml").write_text(
        f'<?xml version="1.0"?><testsuite name="platform-accept-{label}" tests="{len(RESULTS)}" failures="{failures}">'
        + "".join(cases) + "</testsuite>")


def main() -> int:
    mode, label = sys.argv[1], sys.argv[2]
    rc = 0
    try:
        asyncio.run(run(mode, label))
    except Exception:  # noqa: BLE001 - recorded as a failed check
        traceback.print_exc()
        rc = 1
    write_reports(label)
    return rc


if __name__ == "__main__":
    sys.exit(main())
