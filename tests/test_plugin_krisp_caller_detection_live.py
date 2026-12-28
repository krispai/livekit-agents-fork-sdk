"""Live tests for the Krisp AI Caller Detection client, against the real API.

These open real sessions, so they are provider tests, not part of the unit gate:

    uv run pytest --plugin krisp tests/test_plugin_krisp_caller_detection_live.py -v

Environment:

- ``KRISP_API_KEY``: a project API key enabled for AI Caller Detection. Tests that need it
  are skipped without it. ``test_invalid_key_is_refused`` needs only network access.
- ``KRISP_AICD_URL`` (optional): another endpoint, for example staging or a region.
- ``KRISP_AICD_TEST_HUMAN_WAV``, ``KRISP_AICD_TEST_SYNTHETIC_WAV`` (optional): 16-bit PCM
  WAV recordings of one human and one synthetic voice, at least 15 s of speech each. The
  repository carries no such recordings, so the verdict tests are skipped without them.

Each session streams in real time, so a verdict test takes as long as screening does:
a few seconds to about 30 s.
"""

from __future__ import annotations

import asyncio
import os
import wave

import aiohttp
import pytest

from livekit import rtc
from livekit.plugins.krisp import AICallerDetector, CallerDetectionResult

pytestmark = pytest.mark.plugin("krisp")

FRAME_MS = 20

needs_key = pytest.mark.skipif(not os.getenv("KRISP_API_KEY"), reason="KRISP_API_KEY is not set")

# Reasons that mean the client, the network or the account failed, not the detection.
_FAILURE_REASONS = {"connect_failed", "connection_lost", "client_error", "cancelled"}


def _silence(ms: int = FRAME_MS) -> rtc.AudioFrame:
    samples = 16000 * ms // 1000
    return rtc.AudioFrame(
        data=bytes(samples * 2), sample_rate=16000, num_channels=1, samples_per_channel=samples
    )


async def _detect_wav(path: str) -> CallerDetectionResult:
    """Stream a WAV file in real time and return the result."""
    with wave.open(path, "rb") as wav:
        assert wav.getsampwidth() == 2, "test recordings must be 16-bit PCM"
        sample_rate, channels = wav.getframerate(), wav.getnchannels()
        samples_per_frame = sample_rate * FRAME_MS // 1000

        async with aiohttp.ClientSession() as http_session:
            detector = AICallerDetector(http_session=http_session)
            async with detector.stream(metadata={"source": "livekit-plugins-krisp-tests"}) as s:
                result = asyncio.ensure_future(s.result())
                loop = asyncio.get_running_loop()
                start, sent = loop.time(), 0
                while not result.done() and (data := wav.readframes(samples_per_frame)):
                    s.push_frame(
                        rtc.AudioFrame(
                            data=data,
                            sample_rate=sample_rate,
                            num_channels=channels,
                            samples_per_channel=len(data) // (2 * channels),
                        )
                    )
                    sent += 1
                    await asyncio.sleep(max(0.0, start + sent * FRAME_MS / 1000 - loop.time()))
                s.end_input()
                return await result


def _assert_real_session(result: CallerDetectionResult) -> None:
    assert result.reason not in _FAILURE_REASONS, f"session failed: {result}"
    assert result.request_id, f"no session was established: {result}"


async def test_invalid_key_is_refused() -> None:
    """A wrong key resolves to ``unknown`` with the API's error code, without retrying."""
    async with aiohttp.ClientSession() as http_session:
        detector = AICallerDetector(api_key="not-a-real-key", http_session=http_session)
        async with detector.stream() as stream:
            stream.push_frame(_silence())
            result = await asyncio.wait_for(stream.result(), timeout=30)

    assert (result.verdict, result.synthetic_score) == ("unknown", None)
    assert result.reason in {"invalid_api_key", "unauthorized"}, result


@needs_key
async def test_session_is_accepted_and_ends_cleanly() -> None:
    """The hello, the audio format and the real-time pacing are accepted by the real API.

    Three seconds of silence, then the input ends. With no speech there is nothing to
    decide, so the verdict is not asserted; what matters is that the API accepted the
    session, kept it open, and answered ``end_of_audio`` with its final message.
    """
    async with aiohttp.ClientSession() as http_session:
        detector = AICallerDetector(http_session=http_session)
        async with detector.stream(metadata={"source": "livekit-plugins-krisp-tests"}) as stream:
            for _ in range(3000 // FRAME_MS):
                stream.push_frame(_silence())
                await asyncio.sleep(FRAME_MS / 1000)
            stream.end_input()
            result = await asyncio.wait_for(stream.result(), timeout=30)

    _assert_real_session(result)
    assert result.reason == "end_of_audio", result
    assert result.speech_ms == 0, result
    # The API's count of the audio it received shows the stream ran at real time.
    assert 2500 <= result.audio_ms <= 3500, result


@needs_key
async def test_human_recording_is_not_flagged_synthetic() -> None:
    path = os.getenv("KRISP_AICD_TEST_HUMAN_WAV")
    if not path:
        pytest.skip("KRISP_AICD_TEST_HUMAN_WAV is not set")

    result = await asyncio.wait_for(_detect_wav(path), timeout=90)
    _assert_real_session(result)
    assert result.speech_ms > 0, f"the API heard no speech in the recording: {result}"
    assert result.verdict in {"human", "uncertain"}, result
    assert result.synthetic_score is not None and result.synthetic_score < 0.5, result


@needs_key
async def test_synthetic_recording_is_flagged() -> None:
    path = os.getenv("KRISP_AICD_TEST_SYNTHETIC_WAV")
    if not path:
        pytest.skip("KRISP_AICD_TEST_SYNTHETIC_WAV is not set")

    result = await asyncio.wait_for(_detect_wav(path), timeout=90)
    _assert_real_session(result)
    assert result.speech_ms > 0, f"the API heard no speech in the recording: {result}"
    assert result.verdict in {"synthetic", "suspicious"}, result
    assert result.synthetic_score is not None and result.synthetic_score >= 0.5, result
