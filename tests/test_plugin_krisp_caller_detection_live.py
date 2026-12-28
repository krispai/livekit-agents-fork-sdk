"""Live tests for the Krisp AI Caller Detection client, against the real API.

The tests follow the steps of the QA test flow for the API ("AI Caller Detection: test
flow"), and each test name starts with its step number, so a run here can be read next to
a QA run of the same step. Only the cases that can be reached through the client are here:
the client always sends a valid start message and 20 ms audio messages at real time, so
the flow's malformed-message and speed cases cannot be produced with it. The flow's data
set steps (7 to 14) are run with ``examples/caller_detection/run_dataset.py``.

These open real sessions, so they are provider tests, not part of the unit gate:

    uv run pytest --plugin krisp tests/test_plugin_krisp_caller_detection_live.py -v

Environment:

- ``KRISP_API_KEY``: a project API key enabled for AI Caller Detection. Tests that need it
  are skipped without it. The step 1 test needs only network access.
- ``KRISP_AICD_URL`` (optional): another server, for example stage or plive.
- ``KRISP_AICD_TEST_HUMAN_WAV``, ``KRISP_AICD_TEST_SYNTHETIC_WAV`` (optional): 16-bit PCM
  WAV recordings of one real and one AI voice, at least 15 s of speech each. Use files
  from the QA "first check" set. The tests that need them are skipped without them.

Expected verdicts are the flow's: a real voice is ``human``; an AI voice is ``synthetic``
or ``suspicious``. Sessions run at real time, so a verdict test takes up to about 30 s.
"""

from __future__ import annotations

import asyncio
import json
import os
import wave
from typing import Any

import aiohttp
import pytest

from livekit import rtc
from livekit.plugins.krisp import AICallerDetector, CallerDetectionMode, CallerDetectionResult

pytestmark = pytest.mark.plugin("krisp")

FRAME_MS = 20
SOURCE = {"source": "livekit-plugins-krisp-tests"}

needs_key = pytest.mark.skipif(not os.getenv("KRISP_API_KEY"), reason="KRISP_API_KEY is not set")

# Reasons that mean the client, the network or the account failed, not the detection.
_FAILURE_REASONS = {"connect_failed", "connection_lost", "client_error", "cancelled", "timeout"}

SYNTHETIC_VERDICTS = {"synthetic", "suspicious"}


def _recording(variable: str) -> str:
    path = os.getenv(variable)
    if not path:
        pytest.skip(f"{variable} is not set")
    return path


def _silence(ms: int = FRAME_MS) -> rtc.AudioFrame:
    samples = 16000 * ms // 1000
    return rtc.AudioFrame(
        data=bytes(samples * 2), sample_rate=16000, num_channels=1, samples_per_channel=samples
    )


async def _detect_wav(
    path: str,
    *,
    mode: CallerDetectionMode = "screening",
    frame_ms: int = FRAME_MS,
    max_audio_s: float | None = None,
    silence_first_s: float = 0.0,
    metadata: dict[str, Any] | None = None,
) -> CallerDetectionResult:
    """Stream a WAV file through the client at real time and return the result.

    Retries are off, so the result is what one session of the API answered.
    """
    with wave.open(path, "rb") as wav:
        assert wav.getsampwidth() == 2, "test recordings must be 16-bit PCM"
        sample_rate, channels = wav.getframerate(), wav.getnchannels()
        samples_per_frame = sample_rate * frame_ms // 1000

        async with aiohttp.ClientSession() as http_session:
            detector = AICallerDetector(mode=mode, http_session=http_session, max_retries=0)
            async with detector.stream(metadata=metadata or SOURCE) as s:
                result = asyncio.ensure_future(s.result())
                if silence_first_s:
                    s.push_frame(_silence())
                    # The client fills the gap with silence; nothing is pushed meanwhile.
                    await asyncio.sleep(silence_first_s)
                loop = asyncio.get_running_loop()
                start, sent = loop.time(), 0
                while not result.done() and (data := wav.readframes(samples_per_frame)):
                    if max_audio_s is not None and sent * frame_ms / 1000 >= max_audio_s:
                        break
                    s.push_frame(
                        rtc.AudioFrame(
                            data=data,
                            sample_rate=sample_rate,
                            num_channels=channels,
                            samples_per_channel=len(data) // (2 * channels),
                        )
                    )
                    sent += 1
                    await asyncio.sleep(max(0.0, start + sent * frame_ms / 1000 - loop.time()))
                s.end_input()
                return await result


def _assert_normal_end(result: CallerDetectionResult) -> None:
    assert result.reason not in _FAILURE_REASONS, f"session failed: {result}"
    assert result.request_id, f"no session was established: {result}"


# -- Step 1. Sign in -------------------------------------------------------------------------


async def test_step01_key_that_does_not_exist_is_refused() -> None:
    """Flow: "Send a key that does not exist" is refused as unauthorized (403).

    The client reports it as ``unknown`` with the API's error code, and does not retry.
    """
    async with aiohttp.ClientSession() as http_session:
        detector = AICallerDetector(api_key="not-a-real-key", http_session=http_session)
        async with detector.stream() as stream:
            stream.push_frame(_silence())
            result = await asyncio.wait_for(stream.result(), timeout=30)
            error_code = stream.error_code

    assert (result.verdict, result.synthetic_score) == ("unknown", None)
    assert result.reason == "unauthorized", result
    assert error_code == "unauthorized"


# -- Step 2. Start message -------------------------------------------------------------------


@needs_key
@pytest.mark.parametrize("mode", ["screening", "continuous"])
async def test_step02_start_message_is_accepted(mode: CallerDetectionMode) -> None:
    """The client's start message is accepted in both modes, and the session ends normally.

    Three seconds of silence, then the input ends. The API's count of the audio it
    received shows that the stream ran at real time.
    """
    async with aiohttp.ClientSession() as http_session:
        detector = AICallerDetector(mode=mode, http_session=http_session, max_retries=0)
        async with detector.stream(metadata=SOURCE) as stream:
            for _ in range(3000 // FRAME_MS):
                stream.push_frame(_silence())
                await asyncio.sleep(FRAME_MS / 1000)
            stream.end_input()
            result = await asyncio.wait_for(stream.result(), timeout=30)

    _assert_normal_end(result)
    assert result.reason == "end_of_audio", result
    assert result.verdict == "unknown", result
    assert result.speech_ms == 0, result
    assert 2500 <= result.audio_ms <= 3500, result


@needs_key
async def test_step02_customer_data_of_4096_bytes_is_accepted() -> None:
    """Flow: "Extra customer data of 4,096 bytes" is accepted, 4,096 is the limit.

    4,097 bytes never reaches the API: the client refuses it, which a unit test covers.
    """
    metadata = {"k": ""}
    metadata["k"] = "a" * (4096 - len(json.dumps(metadata).encode()))
    assert len(json.dumps(metadata).encode()) == 4096

    async with aiohttp.ClientSession() as http_session:
        detector = AICallerDetector(http_session=http_session, max_retries=0)
        async with detector.stream(metadata=metadata) as stream:
            stream.push_frame(_silence())
            stream.end_input()
            result = await asyncio.wait_for(stream.result(), timeout=30)

    _assert_normal_end(result)


# -- Step 3. Audio messages ------------------------------------------------------------------


@needs_key
async def test_step03_frame_size_does_not_change_the_verdict() -> None:
    """Flow: "Messages of 10, 20 and 200 ms" give the same verdict.

    Here the sizes are those of the frames given to the client. On the wire the client
    always sends 20 ms messages.
    """
    path = _recording("KRISP_AICD_TEST_SYNTHETIC_WAV")
    results = await asyncio.wait_for(
        asyncio.gather(*(_detect_wav(path, frame_ms=ms) for ms in (10, 20, 200))), timeout=120
    )
    for result in results:
        _assert_normal_end(result)
    assert len({r.verdict for r in results}) == 1, results


# -- Step 4. Speed and pauses ----------------------------------------------------------------


@needs_key
async def test_step04_pause_near_the_start_gives_the_normal_verdict() -> None:
    """Flow: "A pause of 5 seconds near the start" gives the normal verdict.

    The client never pauses: it sends silence while it has no audio. So the API sees 5 s
    of silence, then the voice.
    """
    path = _recording("KRISP_AICD_TEST_SYNTHETIC_WAV")
    result = await asyncio.wait_for(_detect_wav(path, silence_first_s=5.0), timeout=120)
    _assert_normal_end(result)
    assert result.verdict in SYNTHETIC_VERDICTS, result


# -- Step 5. End of the call -----------------------------------------------------------------


@needs_key
async def test_step05_end_before_any_audio_is_a_normal_end_with_unknown() -> None:
    """Flow: "The end message before any audio" is a normal end with ``unknown``."""
    async with aiohttp.ClientSession() as http_session:
        detector = AICallerDetector(http_session=http_session, max_retries=0)
        async with detector.stream(metadata=SOURCE) as stream:
            stream.end_input()
            result = await asyncio.wait_for(stream.result(), timeout=30)

    _assert_normal_end(result)
    assert result.verdict == "unknown", result
    assert result.reason == "end_of_audio", result


@needs_key
async def test_step05_short_speech_then_end_is_a_normal_end_with_unknown() -> None:
    """Flow: "Only 1.5 seconds of speech, then the end" is a normal end with ``unknown``.

    The first 1.5 s of the recording are sent, so it must start with speech.
    """
    path = _recording("KRISP_AICD_TEST_HUMAN_WAV")
    result = await asyncio.wait_for(_detect_wav(path, max_audio_s=1.5), timeout=60)
    _assert_normal_end(result)
    assert result.verdict == "unknown", result
    assert result.reason == "end_of_audio", result


@needs_key
@pytest.mark.parametrize("mode", ["screening", "continuous"])
async def test_step05_client_closes_after_3_seconds(mode: CallerDetectionMode) -> None:
    """Flow: "The client closes after 3 seconds, in both modes": no verdict.

    The client reports its own close as ``unknown`` with the reason ``cancelled``.
    """
    async with aiohttp.ClientSession() as http_session:
        detector = AICallerDetector(mode=mode, http_session=http_session, max_retries=0)
        stream = detector.stream(metadata=SOURCE)
        for _ in range(3000 // FRAME_MS):
            stream.push_frame(_silence())
            await asyncio.sleep(FRAME_MS / 1000)
        assert stream.request_id, "the session did not start"
        await stream.aclose()
        result = await stream.result()

    assert (result.verdict, result.reason) == ("unknown", "cancelled"), result


# -- Step 6. First check ---------------------------------------------------------------------


@needs_key
async def test_step06_real_voice_is_human() -> None:
    result = await asyncio.wait_for(
        _detect_wav(_recording("KRISP_AICD_TEST_HUMAN_WAV")), timeout=90
    )
    _assert_normal_end(result)
    assert result.speech_ms > 0, f"the API heard no speech in the recording: {result}"
    assert result.verdict == "human", result
    assert result.synthetic_score is not None and result.synthetic_score < 0.5, result


@needs_key
async def test_step06_ai_voice_is_synthetic_or_suspicious() -> None:
    result = await asyncio.wait_for(
        _detect_wav(_recording("KRISP_AICD_TEST_SYNTHETIC_WAV")), timeout=90
    )
    _assert_normal_end(result)
    assert result.speech_ms > 0, f"the API heard no speech in the recording: {result}"
    assert result.verdict in SYNTHETIC_VERDICTS, result
    assert result.synthetic_score is not None and result.synthetic_score >= 0.5, result


@needs_key
async def test_step07_continuous_gives_the_same_final_verdict_as_screening() -> None:
    """Flow, step 7: the same call in continuous mode gives the same final verdict."""
    path = _recording("KRISP_AICD_TEST_SYNTHETIC_WAV")
    screening, continuous = await asyncio.wait_for(
        asyncio.gather(_detect_wav(path), _detect_wav(path, mode="continuous")), timeout=600
    )
    _assert_normal_end(screening)
    _assert_normal_end(continuous)
    assert continuous.verdict == screening.verdict, (screening, continuous)
