"""Run a labelled set of recordings through the AI Caller Detection client.

This is the LiveKit-side counterpart of the "check the verdict" steps of the QA test flow
for the API. It sends each recording through the same client the connector uses, judges
the verdict by the same rules, and writes results that can be compared call by call with a
run made directly against the API, or with an earlier run of this script.

    export KRISP_API_KEY=...
    python run_dataset.py --manifest set.csv
    python run_dataset.py --human real/ --synthetic ai/ --mode both --concurrency 10
    python run_dataset.py --manifest set.csv --baseline good/results.json

The manifest is a CSV file with a header row:

    file,expected,step,mode,id
    real/anna.wav,human,7 big labelled set,,
    ai/clone-03.wav,synthetic,7 big labelled set,both,
    other/hold-music.wav,unknown,11 other sounds,,
    ivr/menu.wav,,9 automatic messages,,

- ``file``: path to the recording, relative to the manifest. 16-bit WAV is read directly;
  other formats are decoded with PyAV.
- ``expected``: ``human``, ``synthetic``, ``unknown``, or empty to only write the verdict
  down. ``synthetic`` passes on ``synthetic`` or ``suspicious``; ``human`` passes on
  ``human`` only.
- ``human_then_synthetic`` is also accepted as ``expected``, for a continuous call in
  which a real person is followed by an AI voice.
- ``step``, ``mode``, ``id``: optional. ``mode`` is ``screening``, ``continuous`` or
  ``both`` and overrides ``--mode``. ``id`` names the call in results; the default is the
  ``file`` value.

The file list of the QA test audio (``test_audio_list.csv``, with the columns ``step``,
``file``, ``mode``, ``expected_verdict``, ``note``, ``also_for_step_13``) is read as it is:

    python run_dataset.py --manifest AICD_test_audio/test_audio_list.csv --env stage --steps 6
    python run_dataset.py --manifest AICD_test_audio/test_audio_list.csv --step13 --concurrency 10

A failed call whose QA note says that the wrong verdict was seen before ("Known bug",
"Not new", "open") gets the status ``known`` and does not fail the run.

Each call is streamed at real time, so a run takes as long as the audio that is checked.
Every call opens a real session and counts against the account's usage.

Output, in ``--out`` (default ``aicd-results/<time>``): ``results.json``, ``results.csv``,
``report.md`` and ``client.log``. The exit code is 0 when every call passed and matched the
baseline, 1 otherwise, and 2 for bad input or a missing key.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import itertools
import json
import logging
import os
import sys
import time
import wave
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import aiohttp

from livekit import rtc
from livekit.plugins import krisp

SAMPLE_RATE = 16000
AUDIO_SUFFIXES = {".wav", ".mp3", ".flac", ".ogg", ".opus", ".m4a", ".mp4", ".webm", ".aac"}
EXPECTED_VALUES = {"human", "synthetic", "unknown", "human_then_synthetic", ""}
SYNTHETIC_VERDICTS = ("synthetic", "suspicious")

# The servers of the QA test flow.
HOSTS = {
    "prod": "streaming.krisp.ai",
    "plive": "plive.streaming.krisp.ai",
    "stage": "stage.streaming.krisp.ai",
}

# ``expected_verdict`` and ``mode`` as the QA file list writes them.
QA_EXPECTED = {
    "human": "human",
    "synthetic or suspicious": "synthetic",
    "unknown": "unknown",
    "unknown (too little speech)": "unknown",
    "human, then synthetic": "human_then_synthetic",
    "no fixed answer, write it down": "",
    "the checks go on": "",
}
QA_MODES = {"screening and continuous": "both"}
# Protocol cases, not verdict cases: left out unless --steps names them.
QA_STEPS_OFF_BY_DEFAULT = {"1-5"}
MODES = ("screening", "continuous")

# What the client reports when it, the network or this script failed. Anything else in
# ``CallerDetectionResult.reason`` came from the API.
CLIENT_REASONS = {"connect_failed", "connection_lost", "timeout", "cancelled", "client_error"}

# The fields a call is compared on: the same three the QA flow compares.
COMPARED_FIELDS = ("verdict", "end", "error")

CSV_COLUMNS = [
    "id",
    "file",
    "step",
    "mode",
    "expected",
    "verdict",
    "confidence",
    "synthetic_score",
    "end",
    "error",
    "speech_ms",
    "audio_ms",
    "during",
    "verdict_count",
    "last_verdict_ms",
    "request_id",
    "seconds",
    "status",
    "note",
    "qa_note",
]


@dataclass(frozen=True)
class Case:
    id: str
    path: Path
    expected: str
    mode: str
    step: str = ""
    qa_note: str = ""
    step13: bool = False


@dataclass
class CallResult:
    id: str
    file: str
    step: str
    mode: str
    expected: str
    verdict: str = "unknown"
    confidence: float | None = None
    """The API's own confidence, as a direct API client sees it."""
    synthetic_score: float | None = None
    end: str = ""
    """The API's ``end.reason``. Empty when the session did not end normally."""
    error: str = ""
    """The API's ``error.code``, or a client-side reason. Empty for a normal end."""
    speech_ms: int = 0
    audio_ms: int = 0
    request_id: str = ""
    seconds: float = 0.0
    status: str = ""
    """``pass``, ``fail``, ``known`` (failed, and the QA note says it is not new),
    ``recorded`` (nothing expected) or ``flaky`` (passed alone)."""
    note: str = ""
    qa_note: str = ""
    during: str = ""
    """The verdicts received during the call, repeats removed, e.g. ``human>synthetic``."""
    verdict_count: int = 0
    last_verdict_ms: int = 0
    verdicts: list[dict[str, Any]] = field(default_factory=list)
    first_attempt: dict[str, Any] | None = None
    """The failed attempt, when the call was run again alone."""


# -- judging and comparing -------------------------------------------------------------------


def judge(expected: str, verdict: str, error: str, during: str = "") -> tuple[str, str]:
    """Return ``(status, note)`` for one call, by the rules of the QA test flow.

    ``during`` is the sequence of verdicts received during the call, as
    :func:`verdict_sequence` writes it. Only ``human_then_synthetic`` needs it.
    """
    if error:
        return "fail", f"ended with error {error}"
    if expected == "":
        return "recorded", ""
    if expected == "human_then_synthetic":
        seen = during.split(">") if during else []
        ok = "human" in seen and any(
            v in SYNTHETIC_VERDICTS for v in seen[seen.index("human") + 1 :]
        )
        return (
            ("pass", "")
            if ok
            else ("fail", f"expected human, then synthetic; got {during or verdict}")
        )
    if expected == "synthetic":
        ok = verdict in SYNTHETIC_VERDICTS
    else:
        ok = verdict == expected
    return ("pass", "") if ok else ("fail", f"expected {expected}, got {verdict}")


def verdict_sequence(updates: list[dict[str, Any]], final: str) -> str:
    """Join the verdicts of a call in order, without repeats: ``human>synthetic``."""
    seq: list[str] = []
    for verdict in [*(str(u.get("verdict")) for u in updates), final]:
        if not seq or seq[-1] != verdict:
            seq.append(verdict)
    return ">".join(seq)


def is_known(qa_note: str) -> bool:
    """Whether a QA note says that a wrong verdict was seen there before."""
    note = qa_note.lower()
    if "fixed" in note:
        return False
    return note.startswith(("known bug", "not new")) or "open:" in note


def compare(result: CallResult, baseline: dict[str, str]) -> list[str]:
    """List the compared fields in which a call differs from its saved good result."""
    diffs = []
    for name in COMPARED_FIELDS:
        if name not in baseline:
            continue
        saved, got = (baseline[name] or "").strip(), getattr(result, name)
        if saved != got:
            diffs.append(f"{name}: saved {saved or '-'}, got {got or '-'}")
    return diffs


# -- input -----------------------------------------------------------------------------------


def load_manifest(path: Path, default_mode: str) -> list[Case]:
    """Read a manifest in this script's format or in the format of the QA file list."""
    cases: list[Case] = []
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames or "file" not in reader.fieldnames:
            raise ValueError(f"{path}: the manifest needs a header row with a 'file' column")
        qa_list = "expected_verdict" in reader.fieldnames
        for line, row in enumerate(reader, start=2):
            file = (row.get("file") or "").strip()
            if not file:
                continue
            expected = (
                (row.get("expected_verdict" if qa_list else "expected") or "").strip().lower()
            )
            mode = (row.get("mode") or "").strip().lower()
            if qa_list:
                if expected not in QA_EXPECTED:
                    raise ValueError(f"{path}:{line}: unknown expected_verdict {expected!r}")
                expected, mode = QA_EXPECTED[expected], QA_MODES.get(mode, mode)
            if expected not in EXPECTED_VALUES:
                raise ValueError(f"{path}:{line}: expected must be human, synthetic or unknown")
            mode = mode or default_mode
            if mode not in (*MODES, "both"):
                raise ValueError(f"{path}:{line}: mode must be screening, continuous or both")
            for m in MODES if mode == "both" else (mode,):
                cases.append(
                    Case(
                        id=(row.get("id") or "").strip() or file,
                        path=(path.parent / file).resolve(),
                        expected=expected,
                        mode=m,
                        step=(row.get("step") or "").strip(),
                        qa_note=(row.get("note") or "").strip() if qa_list else "",
                        step13=(row.get("also_for_step_13") or "").strip().lower() == "yes",
                    )
                )
    return cases


def select_cases(
    cases: list[Case], *, steps: set[str] | None, step13: bool, modes: set[str] | None
) -> list[Case]:
    """Apply --steps, --step13 and --only-mode."""
    if step13:
        cases = [c for c in cases if c.step13]
    if steps is not None:
        cases = [c for c in cases if c.step in steps]
    else:
        cases = [c for c in cases if c.step not in QA_STEPS_OFF_BY_DEFAULT]
    if modes is not None:
        cases = [c for c in cases if c.mode in modes]
    return cases


def cases_from_dir(directory: Path, expected: str, default_mode: str) -> list[Case]:
    if not directory.is_dir():
        raise ValueError(f"{directory}: not a folder")
    files = sorted(p for p in directory.rglob("*") if p.suffix.lower() in AUDIO_SUFFIXES)
    return [
        Case(
            id=f"{directory.name}/{p.relative_to(directory).as_posix()}",
            path=p,
            expected=expected,
            mode=m,
        )
        for p in files
        for m in (MODES if default_mode == "both" else (default_mode,))
    ]


def load_baseline(path: Path) -> dict[tuple[str, str], dict[str, str]]:
    """Read saved good results: this script's ``results.json`` or ``results.csv``, or any
    CSV with ``id`` (or ``file``), ``mode`` and some of ``verdict``, ``end``, ``error``."""
    if path.suffix.lower() == ".json":
        rows = json.loads(path.read_text(encoding="utf-8"))["calls"]
    else:
        with path.open(newline="", encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
    baseline: dict[tuple[str, str], dict[str, str]] = {}
    for row in rows:
        key = str(row.get("id") or row.get("file") or "").strip()
        mode = str(row.get("mode") or "screening").strip().lower()
        if key:
            baseline[(key, mode)] = {
                k: str(row[k] or "") for k in COMPARED_FIELDS if row.get(k) is not None
            }
    return baseline


def find_baseline(
    baseline: dict[tuple[str, str], dict[str, str]], case: Case
) -> dict[str, str] | None:
    """Match by ID, then by file name, so a set stored under another folder still matches."""
    if (case.id, case.mode) in baseline:
        return baseline[(case.id, case.mode)]
    by_name = [
        row
        for (key, mode), row in baseline.items()
        if mode == case.mode and Path(key).name == case.path.name
    ]
    return by_name[0] if len(by_name) == 1 else None


def iter_frames(path: Path, frame_ms: int) -> Iterator[rtc.AudioFrame]:
    """Yield a recording as audio frames of ``frame_ms`` each."""
    try:
        wav = wave.open(str(path), "rb")
    except (wave.Error, EOFError):
        wav = None
    if wav is not None:
        with wav:
            if wav.getsampwidth() == 2:
                rate, channels = wav.getframerate(), wav.getnchannels()
                while data := wav.readframes(rate * frame_ms // 1000):
                    yield rtc.AudioFrame(
                        data=data,
                        sample_rate=rate,
                        num_channels=channels,
                        samples_per_channel=len(data) // (2 * channels),
                    )
                return

    import av  # a dependency of livekit-agents

    size = SAMPLE_RATE * frame_ms // 1000 * 2
    buf = bytearray()
    with av.open(str(path)) as container:
        resampler = av.AudioResampler(format="s16", layout="mono", rate=SAMPLE_RATE)
        # The final None flushes the resampler.
        for decoded in itertools.chain(container.decode(audio=0), [None]):
            for out in resampler.resample(decoded):
                buf += out.to_ndarray().tobytes()
            while len(buf) >= size or (decoded is None and buf):
                data = bytes(buf[:size])
                del buf[:size]
                yield rtc.AudioFrame(
                    data=data,
                    sample_rate=SAMPLE_RATE,
                    num_channels=1,
                    samples_per_channel=len(data) // 2,
                )


# -- running ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class RunOptions:
    url: str | None
    frame_ms: int = 20
    max_seconds: float = 3600.0
    source: str = "run_dataset"


async def run_case(
    case: Case, options: RunOptions, http_session: aiohttp.ClientSession
) -> CallResult:
    out = CallResult(
        id=case.id,
        file=str(case.path),
        step=case.step,
        mode=case.mode,
        expected=case.expected,
        qa_note=case.qa_note,
    )
    started = time.monotonic()
    try:
        # No retries and no 30 s screening deadline: both would hide what the API did,
        # and a direct API run has neither.
        detector = krisp.AICallerDetector(
            mode=case.mode,  # type: ignore[arg-type]
            url=options.url,
            http_session=http_session,
            max_retries=0,
            result_timeout=options.max_seconds,
        )
        async with detector.stream(metadata={"source": options.source}) as stream:
            pending = asyncio.ensure_future(stream.result())
            loop = asyncio.get_running_loop()
            start, sent_ms = loop.time(), 0
            for frame in iter_frames(case.path, options.frame_ms):
                if pending.done():  # screening ends before the recording does
                    break
                stream.push_frame(frame)
                sent_ms += frame.samples_per_channel * 1000 // frame.sample_rate
                await asyncio.sleep(max(0.0, start + sent_ms / 1000 - loop.time()))
            stream.end_input()
            result = await pending
            out.verdicts = stream.verdict_updates
            api_error = stream.error_code
    except Exception as e:  # a bad file must not stop the run
        out.seconds = round(time.monotonic() - started, 1)
        out.error = "file_error"
        out.status, out.note = "fail", f"{type(e).__name__}: {e}"
        return out

    out.seconds = round(time.monotonic() - started, 1)
    out.verdict = result.verdict
    out.synthetic_score = result.synthetic_score
    if result.synthetic_score is not None:
        score = result.synthetic_score
        out.confidence = round(1 - score, 6) if result.verdict == "human" else score
    out.speech_ms, out.audio_ms = result.speech_ms, result.audio_ms
    out.request_id = result.request_id or ""
    if api_error or result.reason in CLIENT_REASONS:
        out.error = api_error or result.reason
    else:
        out.end = result.reason
    out.during = verdict_sequence(out.verdicts, out.verdict)
    out.verdict_count = len(out.verdicts)
    out.last_verdict_ms = int(out.verdicts[-1]["at_ms"]) if out.verdicts else 0
    out.status, out.note = judge(case.expected, out.verdict, out.error, out.during)
    return out


def mark_known(result: CallResult) -> None:
    """A failure that the QA note already describes is not a new one."""
    if result.status == "fail" and result.error == "" and is_known(result.qa_note):
        result.status = "known"


def apply_baseline(result: CallResult, saved: dict[str, str] | None) -> None:
    if saved is None:
        return
    diffs = compare(result, saved)
    if diffs:
        result.status = "fail"
        result.note = "; ".join(
            filter(None, [result.note, "differs from baseline: " + ", ".join(diffs)])
        )


async def run_all(
    cases: list[Case],
    options: RunOptions,
    *,
    concurrency: int,
    rerun_failed: bool,
    baseline: dict[tuple[str, str], dict[str, str]] | None,
) -> list[CallResult]:
    gate = asyncio.Semaphore(max(1, concurrency))
    done = 0

    async with aiohttp.ClientSession() as http_session:

        async def one(case: Case) -> CallResult:
            nonlocal done
            async with gate:
                result = await run_case(case, options, http_session)
            if baseline is not None:
                apply_baseline(result, find_baseline(baseline, case))
            mark_known(result)
            done += 1
            print(
                f"[{done}/{len(cases)}] {result.status:8} {result.mode:10} "
                f"{result.verdict:10} {result.end or result.error:20} {result.id}",
                file=sys.stderr,
            )
            return result

        results = list(await asyncio.gather(*(one(c) for c in cases)))

        if rerun_failed:
            # Run every failed call again, alone, to show if the failure is real.
            for i, case in enumerate(cases):
                if results[i].status != "fail" or results[i].error == "file_error":
                    continue
                first = results[i]
                again = await run_case(case, options, http_session)
                if baseline is not None:
                    apply_baseline(again, find_baseline(baseline, case))
                again.first_attempt = {
                    k: getattr(first, k) for k in ("verdict", "end", "error", "request_id", "note")
                }
                mark_known(again)
                if again.status != "fail":
                    again.status = "flaky"
                    again.note = f"failed first ({first.note}), passed when run again alone"
                results[i] = again
                print(f"[rerun] {again.status:8} {again.id}", file=sys.stderr)
    return results


# -- output ----------------------------------------------------------------------------------


class _LogFormatter(logging.Formatter):
    """Add the client's structured fields, which the default formatter drops."""

    def format(self, record: logging.LogRecord) -> str:
        line = super().format(record)
        extra = {
            k: getattr(record, k) for k in ("request_id", "reason", "mode") if hasattr(record, k)
        }
        return f"{line} {json.dumps(extra)}" if extra else line


def key_found_in(out_dir: Path, api_key: str) -> list[str]:
    """Names of output files that contain the API key. There must be none."""
    return [
        p.name
        for p in sorted(out_dir.iterdir())
        if p.is_file() and api_key in p.read_text(encoding="utf-8", errors="replace")
    ]


def write_report(
    out_dir: Path,
    results: list[CallResult],
    *,
    url: str,
    label: str,
    concurrency: int,
    baseline_path: Path | None,
    unmatched: int,
    leaks: list[str],
) -> None:
    counts = {
        s: sum(r.status == s for r in results)
        for s in ("pass", "fail", "known", "flaky", "recorded")
    }
    lines = [
        "# AI Caller Detection: data set run through the LiveKit client",
        "",
        f"- Date: {time.strftime('%Y-%m-%d %H:%M:%S %z')}",
        f"- Server: {label or 'not named'} (`{url}`)",
        f"- Calls: {len(results)}, at most {concurrency} at once",
        f"- Passed: {counts['pass']}. Failed: {counts['fail']}. "
        f"Failed as the QA note says (known): {counts['known']}. "
        f"Failed once, passed alone: {counts['flaky']}. Only written down: {counts['recorded']}",
    ]
    if baseline_path is not None:
        lines.append(f"- Baseline: `{baseline_path}`. Calls with no saved result: {unmatched}")
    lines.append(
        "- API key in the output files: "
        + (f"**FOUND in {', '.join(leaks)}**" if leaks else "not found")
    )

    lines += [
        "",
        "## By step and mode",
        "",
        "| Step | Mode | Calls | Pass | Fail | Known | Flaky | Written down |",
        "|---|---|---|---|---|---|---|---|",
    ]
    groups: dict[tuple[str, str], list[CallResult]] = {}
    for r in results:
        groups.setdefault((r.step or "-", r.mode), []).append(r)
    for (step, mode), rows in groups.items():
        n = {s: sum(r.status == s for r in rows) for s in counts}
        lines.append(
            f"| {step} | {mode} | {len(rows)} | {n['pass']} | {n['fail']} | {n['known']} | {n['flaky']} "
            f"| {n['recorded']} |"
        )

    problems = [r for r in results if r.status in ("fail", "known", "flaky")]
    problems.sort(key=lambda r: ("fail", "flaky", "known").index(r.status))
    lines += ["", "## Differences", ""]
    if not problems:
        lines.append("None.")
    else:
        lines += [
            "| Call | Mode | Status | Verdict | During the call | End or error | Session "
            "| What differs | QA note |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
        for r in problems:
            lines.append(
                f"| {r.id} | {r.mode} | {r.status} | {r.verdict} | {r.during or '-'} "
                f"| {r.end or r.error} | {r.request_id or '-'} | {r.note} | {r.qa_note} |"
            )

    lines += [
        "",
        "A call expected to be `synthetic` passes on `synthetic` or `suspicious`. A call "
        "expected to be `human` passes on `human` only. Any error fails the call. With a "
        "baseline, a call also fails when its verdict, end or error differs from the saved "
        "result. `known` is a call that failed where the QA note says a wrong verdict was "
        "seen before.",
        "",
    ]
    (out_dir / "report.md").write_text("\n".join(lines), encoding="utf-8")


def write_results(out_dir: Path, results: list[CallResult], meta: dict[str, Any]) -> None:
    (out_dir / "results.json").write_text(
        json.dumps({**meta, "calls": [asdict(r) for r in results]}, indent=2), encoding="utf-8"
    )
    with (out_dir / "results.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for r in results:
            writer.writerow({k: "" if v is None else v for k, v in asdict(r).items()})


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(__doc__ or "").splitlines()[0],
        epilog="The manifest columns and the output files are described at the top of this file.",
    )
    parser.add_argument("--manifest", type=Path, help="CSV file that lists the recordings")
    parser.add_argument("--human", type=Path, action="append", default=[], metavar="DIR",
                        help="folder of real voices (repeatable)")  # fmt: skip
    parser.add_argument("--synthetic", type=Path, action="append", default=[], metavar="DIR",
                        help="folder of AI voices (repeatable)")  # fmt: skip
    parser.add_argument("--mode", choices=[*MODES, "both"], default="screening")
    parser.add_argument("--concurrency", type=int, default=1,
                        help="calls at the same time (the account limit is 10)")  # fmt: skip
    parser.add_argument("--baseline", type=Path, help="saved good results to compare with")
    parser.add_argument("--no-rerun", action="store_true",
                        help="don't run failed calls again alone")  # fmt: skip
    parser.add_argument("--frame-ms", type=int, default=20,
                        help="size of the audio frames given to the client (default 20)")  # fmt: skip
    parser.add_argument("--url", help="API endpoint (default: KRISP_AICD_URL or production)")
    parser.add_argument("--env", choices=sorted(HOSTS), help="server of the QA test flow")
    parser.add_argument("--label", default="", help="server name for the report, e.g. stage")
    parser.add_argument("--steps", help="only these steps of the manifest, e.g. 6,7,14")
    parser.add_argument("--step13", action="store_true",
                        help="only the files marked for step 13 in the QA file list")  # fmt: skip
    parser.add_argument("--only-mode", choices=MODES, help="leave out calls in the other mode")
    parser.add_argument("--limit", type=int, help="run only the first N calls")
    parser.add_argument("--list", action="store_true",
                        help="print the calls that would run, and stop")  # fmt: skip
    parser.add_argument("--out", type=Path, help="output folder")
    args = parser.parse_args()

    api_key = os.getenv("KRISP_API_KEY")
    if not api_key and not args.list:
        print("error: KRISP_API_KEY is not set", file=sys.stderr)
        return 2
    if not 10 <= args.frame_ms <= 1000:
        print("error: --frame-ms must be from 10 to 1000", file=sys.stderr)
        return 2

    try:
        cases = load_manifest(args.manifest, args.mode) if args.manifest else []
        for directory in args.human:
            cases += cases_from_dir(directory, "human", args.mode)
        for directory in args.synthetic:
            cases += cases_from_dir(directory, "synthetic", args.mode)
        baseline = load_baseline(args.baseline) if args.baseline else None
    except (ValueError, OSError, KeyError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    cases = select_cases(
        cases,
        steps={x.strip() for x in args.steps.split(",")} if args.steps else None,
        step13=args.step13,
        modes={args.only_mode} if args.only_mode else None,
    )[: args.limit]
    if not cases:
        print("error: no recordings. Give --manifest, --human or --synthetic", file=sys.stderr)
        return 2
    if args.list:
        for c in cases:
            print(f"{c.step:5} {c.mode:10} {c.expected or '-':20} {c.id}")
        print(f"{len(cases)} calls")
        return 0
    assert api_key

    out_dir: Path = args.out or Path("aicd-results") / time.strftime("%Y%m%d-%H%M%S")
    out_dir.mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(out_dir / "client.log", mode="w", encoding="utf-8")
    handler.setFormatter(_LogFormatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    logging.getLogger().addHandler(handler)
    logging.getLogger().setLevel(logging.INFO)

    url = (
        args.url
        or (f"wss://{HOSTS[args.env]}/vs/aicd" if args.env else None)
        or os.getenv("KRISP_AICD_URL")
        or krisp.caller_detection.DEFAULT_URL
    )
    label = args.label or args.env or ""
    options = RunOptions(url=url, frame_ms=args.frame_ms)
    results = asyncio.run(
        run_all(
            cases,
            options,
            concurrency=args.concurrency,
            rerun_failed=not args.no_rerun,
            baseline=baseline,
        )
    )
    handler.close()

    unmatched = (
        sum(find_baseline(baseline, c) is None for c in cases) if baseline is not None else 0
    )
    write_results(
        out_dir,
        results,
        {
            "url": url,
            "label": label,
            "concurrency": args.concurrency,
            "frame_ms": args.frame_ms,
            "baseline": str(args.baseline) if args.baseline else None,
        },
    )
    leaks = key_found_in(out_dir, api_key)
    write_report(
        out_dir,
        results,
        url=url,
        label=label,
        concurrency=args.concurrency,
        baseline_path=args.baseline,
        unmatched=unmatched,
        leaks=leaks,
    )

    failed = sum(r.status == "fail" for r in results)
    known = sum(r.status == "known" for r in results)
    print(f"{len(results)} calls, {failed} failed, {known} known. Report: {out_dir / 'report.md'}")
    return 1 if failed or leaks else 0


if __name__ == "__main__":
    sys.exit(main())
