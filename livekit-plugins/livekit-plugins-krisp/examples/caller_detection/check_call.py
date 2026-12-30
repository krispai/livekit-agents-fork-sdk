"""Check the connector on one real call, and print PASS or FAIL.

Starts the connector, waits for one call, and checks five things: the connector joins the
call hidden, the Krisp API returns a verdict, the verdict is the expected one, the result
reaches the room as a data message, and the connector leaves.

    python check_call.py                    # browser: open the printed link and speak
    python check_call.py --expect ai        # browser: play an AI voice into the microphone
    python check_call.py --phone            # phone: call the number of your dispatch rule

Needs LIVEKIT_URL, LIVEKIT_API_KEY, LIVEKIT_API_SECRET and KRISP_API_KEY (from .env).
Exit code 0 is PASS, 1 is FAIL, 2 is a setup problem.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import re
import signal
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote

from dotenv import load_dotenv

from livekit import api, rtc

load_dotenv()

HERE = Path(__file__).resolve().parent
TOPIC = "krisp.caller_detection"
REQUIRED = ("LIVEKIT_URL", "LIVEKIT_API_KEY", "LIVEKIT_API_SECRET", "KRISP_API_KEY")
EXPECTED = {
    "human": {"human"},
    "ai": {"synthetic", "suspicious"},
    "any": {"human", "uncertain", "suspicious", "synthetic"},
}
# What the final line calls the caller, for each verdict of the API.
CALLER = {
    "human": "HUMAN",
    "synthetic": "BOT",
    "suspicious": "BOT (suspicious: probably an AI voice)",
    "uncertain": "UNCERTAIN (the API could not decide)",
    "unknown": "UNKNOWN (no verdict)",
}
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_JSON = re.compile(r"(\{.*\})\s*$")


class Checks:
    """Prints one line per check and remembers if any failed."""

    def __init__(self) -> None:
        self.failed = False

    def ok(self, name: str, detail: str = "") -> None:
        print(f"  [ OK ] {name}" + (f": {detail}" if detail else ""), flush=True)

    def fail(self, name: str, detail: str = "") -> None:
        self.failed = True
        print(f"  [FAIL] {name}" + (f": {detail}" if detail else ""), flush=True)

    def put(self, passed: bool, name: str, detail: str = "") -> None:
        (self.ok if passed else self.fail)(name, detail)


class ConnectorLog:
    """Reads the connector's output and keeps the lines this check needs."""

    def __init__(self) -> None:
        self.registered = asyncio.Event()
        self.job = asyncio.Event()
        self.done = asyncio.Event()
        self.room: str | None = None
        self.result: dict[str, Any] | None = None
        self.result_at: float | None = None
        self.no_caller = False

    async def read(self, stream: asyncio.StreamReader, path: Path) -> None:
        with path.open("w") as out:
            async for raw in stream:
                line = _ANSI.sub("", raw.decode(errors="replace")).rstrip()
                out.write(line + "\n")
                out.flush()
                found = _JSON.search(line)
                fields: dict[str, Any] = {}
                if found:
                    with contextlib.suppress(ValueError):
                        fields = json.loads(found.group(1))
                if "registered worker" in line:
                    self.registered.set()
                elif "received job request" in line and not self.job.is_set():
                    self.room = fields.get("room")
                    self.job.set()
                elif " - caller detection result " in line and self.result is None:
                    self.result = fields
                    self.result_at = time.monotonic()
                elif "no caller joined" in line:
                    self.no_caller = True
                    self.done.set()
                elif "process exiting" in line:
                    self.done.set()
        self.done.set()


def token(room: str, identity: str, *, hidden: bool, agent: str | None = None) -> str:
    grants = api.VideoGrants(
        room_join=True,
        room=room,
        hidden=hidden,
        can_publish=not hidden,
        can_publish_data=not hidden,
        can_subscribe=True,
    )
    built = (
        api.AccessToken().with_identity(identity).with_ttl(timedelta(hours=1)).with_grants(grants)
    )
    if agent:
        built = built.with_room_config(
            api.RoomConfiguration(agents=[api.RoomAgentDispatch(agent_name=agent)])
        )
    return built.to_jwt()


async def phone_setup(lk: api.LiveKitAPI, agent: str) -> str:
    """Say which number to call, from the project's SIP dispatch rules. Never raises."""
    try:
        rules = (await lk.sip.list_sip_dispatch_rule(api.ListSIPDispatchRuleRequest())).items
        trunks = (await lk.sip.list_sip_inbound_trunk(api.ListSIPInboundTrunkRequest())).items
    except Exception as e:  # a missing permission must not stop the check
        return f"could not read the SIP setup ({type(e).__name__}); call your number"
    mine = [r for r in rules if any(a.agent_name == agent for a in r.room_config.agents)]
    if not mine:
        return (
            f"WARNING: no SIP dispatch rule starts the agent '{agent}'. "
            "Add it to the rule (see dispatch-rule.example.json), or the call is not screened"
        )
    numbers: set[str] = set()
    for rule in mine:
        numbers.update(rule.numbers)
        numbers.update(rule.inbound_numbers)
        for trunk in trunks:
            if not rule.trunk_ids or trunk.sip_trunk_id in rule.trunk_ids:
                numbers.update(trunk.numbers)
    if numbers:
        return "call " + " or ".join(sorted(numbers))
    return "call the number of your dispatch rule"


async def watch_connector(
    lk: api.LiveKitAPI, room: str, seen: dict[str, Any], stop: asyncio.Event
) -> None:
    """Ask the server who is in the room. Only the server lists hidden participants."""
    while not stop.is_set():
        with contextlib.suppress(Exception):
            listed = await lk.room.list_participants(api.ListParticipantsRequest(room=room))
            agents = [p for p in listed.participants if p.kind == api.ParticipantInfo.Kind.AGENT]
            if agents:
                seen["joined"] = True
                seen["hidden"] = all(p.permission.hidden for p in agents)
                seen["can_publish"] = any(p.permission.can_publish for p in agents)
            seen["present"] = bool(agents)
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), 1.0)


async def run(args: argparse.Namespace, summary: dict[str, Any]) -> int:
    missing = [name for name in REQUIRED if not os.getenv(name)]
    if missing:
        print(f"Setup problem: {', '.join(missing)} not set. Put them in .env next to this file.")
        return 2

    out_dir = Path(args.out or HERE / "aicd-results" / time.strftime("call-%Y%m%d-%H%M%S"))
    out_dir.mkdir(parents=True, exist_ok=True)
    log_path = out_dir / "connector.log"
    checks = Checks()

    env = dict(os.environ, PYTHONUNBUFFERED="1")
    if args.phone:
        agent = os.getenv("KRISP_AICD_AGENT_NAME", "krisp-caller-detection")
        env["KRISP_AICD_CALLER_KINDS"] = "sip"
    else:
        # A name of its own, so that no other running connector takes this call.
        agent = f"krisp-caller-detection-check-{int(time.time())}"
        env["KRISP_AICD_CALLER_KINDS"] = "sip,standard"
    env["KRISP_AICD_AGENT_NAME"] = agent
    env["KRISP_AICD_CALLER_JOIN_TIMEOUT"] = str(args.wait)

    print("\n1. Start the connector", flush=True)
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(HERE / "connector.py"),
        "dev",
        cwd=HERE,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    log = ConnectorLog()
    assert proc.stdout is not None
    reader = asyncio.create_task(log.read(proc.stdout, log_path))
    lk = api.LiveKitAPI()
    observer = rtc.Room()
    stop_watch = asyncio.Event()
    watcher: asyncio.Task[None] | None = None
    seen: dict[str, Any] = {}
    messages: list[tuple[float, dict[str, Any]]] = []
    caller_at: list[float] = []

    try:
        try:
            await asyncio.wait_for(log.registered.wait(), 30)
        except asyncio.TimeoutError:
            checks.fail("connector registered with LiveKit", "not within 30 s; check LIVEKIT_*")
            return 1
        checks.ok("connector registered with LiveKit", f"agent name {agent}")

        print("\n2. Make the call", flush=True)
        if args.phone:
            print(f"  Now {await phone_setup(lk, agent)}, and speak for 10 seconds.", flush=True)
        else:
            room_name = f"aicd-check-{int(time.time())}"
            link = (
                "https://meet.livekit.io/custom?liveKitUrl="
                + quote(os.environ["LIVEKIT_URL"], safe="")
                + "&token="
                + token(room_name, "test-caller", hidden=False, agent=agent)
            )
            voice = "play an AI voice into the microphone" if args.expect == "ai" else "speak"
            print(
                f"  Open this link, allow the microphone, and {voice} for 10 seconds:\n", flush=True
            )
            print(f"  {link}\n", flush=True)
        print(f"  Waiting up to {args.wait} s for the call...", flush=True)

        try:
            await asyncio.wait_for(log.job.wait(), args.wait)
        except asyncio.TimeoutError:
            checks.fail("call reached the connector", f"no call within {args.wait} s")
            return 1
        room_name = log.room or ""
        checks.ok("call reached the connector", f"room {room_name}")

        # A hidden listener in the room: it gets what the customer's bot would get.
        def on_data(packet: rtc.DataPacket) -> None:
            if packet.topic == TOPIC:
                with contextlib.suppress(ValueError):
                    messages.append((time.monotonic(), json.loads(packet.data)))

        def on_joined(participant: rtc.RemoteParticipant) -> None:
            if participant.kind != rtc.ParticipantKind.PARTICIPANT_KIND_AGENT and not caller_at:
                caller_at.append(time.monotonic())

        observer.on("data_received", on_data)
        observer.on("participant_connected", on_joined)
        await observer.connect(
            os.environ["LIVEKIT_URL"],
            token(room_name, "aicd-check-listener", hidden=True),
            rtc.RoomOptions(auto_subscribe=False),
        )
        for participant in observer.remote_participants.values():
            on_joined(participant)
        watcher = asyncio.create_task(watch_connector(lk, room_name, seen, stop_watch))

        try:
            await asyncio.wait_for(log.done.wait(), args.wait + 120)
        except asyncio.TimeoutError:
            pass
        await asyncio.sleep(1.5)  # the data message and the last server answer

        print("\n3. Result", flush=True)
        result = log.result
        if result is None:
            why = "no caller joined the room" if log.no_caller else "the connector gave no result"
            checks.fail("Krisp API returned a verdict", why)
            return 1
        verdict = str(result.get("verdict"))
        summary["caller"] = CALLER.get(verdict, verdict.upper())
        summary["score"] = result.get("synthetic_score")
        score = result.get("synthetic_score")
        detail = (
            f"{verdict}, synthetic score {score}, speech {result.get('speech_ms')} ms, "
            f"reason {result.get('reason')}"
        )
        checks.put(verdict != "unknown", "Krisp API returned a verdict", detail)
        wanted = EXPECTED[args.expect]
        checks.put(
            verdict in wanted,
            "verdict is the expected one",
            f"expected {' or '.join(sorted(wanted))}, got {verdict}",
        )
        if messages:
            _, body = messages[0]
            same = body.get("verdict") == verdict and body.get("synthetic_score") == score
            checks.put(
                same,
                "result reached the room as a data message",
                f"topic {TOPIC}" if same else f"but it differs: {body}",
            )
        else:
            checks.fail("result reached the room as a data message", f"nothing on topic {TOPIC}")
        if caller_at and log.result_at is not None:
            checks.ok("time", f"{log.result_at - caller_at[0]:.1f} s from caller joining to result")

        print("\n4. Connector in the room", flush=True)
        if not seen.get("joined"):
            checks.fail("connector joined the room", "the server never listed it")
        else:
            checks.put(bool(seen.get("hidden")), "connector is hidden from the caller and the bot")
            checks.put(not seen.get("can_publish"), "connector cannot send audio into the call")
            for _ in range(10):
                if not seen.get("present"):
                    break
                await asyncio.sleep(1)
            checks.put(not seen.get("present"), "connector left the room after the result")
        return 1 if checks.failed else 0
    finally:
        stop_watch.set()
        if watcher is not None:
            await asyncio.gather(watcher, return_exceptions=True)
        with contextlib.suppress(Exception):
            await observer.disconnect()
        with contextlib.suppress(Exception):
            await lk.aclose()
        if proc.returncode is None:
            proc.send_signal(signal.SIGINT)
            try:
                await asyncio.wait_for(proc.wait(), 10)
            except asyncio.TimeoutError:
                proc.kill()
        await asyncio.gather(reader, return_exceptions=True)
        print(f"\nConnector log: {log_path}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--expect",
        choices=sorted(EXPECTED),
        default="human",
        help="who is calling: human (default), ai (passes on synthetic or suspicious), any",
    )
    parser.add_argument("--phone", action="store_true", help="wait for a real phone call")
    parser.add_argument("--wait", type=int, default=300, help="seconds to wait for the call")
    parser.add_argument("--out", help="folder for the connector log")
    args = parser.parse_args()

    summary: dict[str, Any] = {}
    code = asyncio.run(run(args, summary))
    if code != 2:
        caller = summary.get("caller", "NOT DETECTED (no result)")
        score = summary.get("score")
        lines = [f"CALLER: {caller}"]
        if score is not None:
            lines.append(f"SCORE:  {score:.2f}  (0 = human, 1 = AI voice)")
        lines.append("TEST:   " + ("PASS" if code == 0 else "FAIL"))
        bar = "=" * max(len(line) for line in lines)
        print("\n".join(["", bar, *lines, bar, ""]), flush=True)
    sys.exit(code)


if __name__ == "__main__":
    main()
