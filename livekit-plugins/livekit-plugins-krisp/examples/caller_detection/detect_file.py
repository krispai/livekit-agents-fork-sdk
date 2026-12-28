"""Check one audio file with the Krisp AI Caller Detection API, without LiveKit.

Streams a WAV file to the API in real time, the same way the connector streams a call,
and prints the result. Use it to confirm your API key works and to try sample recordings.

    export KRISP_API_KEY=...
    python detect_file.py caller.wav
    python detect_file.py caller.wav --mode continuous
    python detect_file.py caller.wav --url wss://<other-endpoint>/vs/aicd

The file must be 16-bit PCM WAV; any sample rate, mono or stereo. It should contain one
voice only, as on the caller's side of a phone call.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
import wave

import aiohttp

from livekit import rtc
from livekit.plugins import krisp

FRAME_MS = 20


async def detect_file(
    path: str, *, mode: krisp.CallerDetectionMode = "screening", url: str | None = None
) -> krisp.CallerDetectionResult:
    with wave.open(path, "rb") as wav:
        if wav.getsampwidth() != 2:
            raise ValueError(f"{path}: expected 16-bit PCM, got {8 * wav.getsampwidth()}-bit")
        sample_rate, channels = wav.getframerate(), wav.getnchannels()
        samples_per_frame = sample_rate * FRAME_MS // 1000

        async with aiohttp.ClientSession() as http_session:
            detector = krisp.AICallerDetector(mode=mode, url=url, http_session=http_session)
            async with detector.stream(metadata={"source": "detect_file"}) as stream:
                result = asyncio.ensure_future(stream.result())
                loop = asyncio.get_running_loop()
                start, sent = loop.time(), 0
                # Stop reading once the result is in: screening ends before the file does.
                while not result.done() and (data := wav.readframes(samples_per_frame)):
                    stream.push_frame(
                        rtc.AudioFrame(
                            data=data,
                            sample_rate=sample_rate,
                            num_channels=channels,
                            samples_per_channel=len(data) // (2 * channels),
                        )
                    )
                    sent += 1
                    # Real time: the API refuses audio sent faster than it was spoken.
                    await asyncio.sleep(max(0.0, start + sent * FRAME_MS / 1000 - loop.time()))
                stream.end_input()
                return await result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("wav", help="16-bit PCM WAV file with the caller's voice")
    parser.add_argument("--mode", choices=["screening", "continuous"], default="screening")
    parser.add_argument("--url", help="API endpoint (default: KRISP_AICD_URL or production)")
    parser.add_argument("-v", "--verbose", action="store_true", help="show client logs")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING)
    try:
        result = asyncio.run(detect_file(args.wav, mode=args.mode, url=args.url))
    except (ValueError, OSError, wave.Error) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2

    print(json.dumps(result.to_dict(), indent=2))
    # Exit 1 when there is no verdict, so the script is usable in a shell check.
    return 0 if result.verdict != "unknown" else 1


if __name__ == "__main__":
    sys.exit(main())
