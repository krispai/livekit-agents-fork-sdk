# Krisp AI Caller Detection connector for LiveKit

The connector tells you whether the person calling your voice bot is a synthetic voice. It joins
the call as a hidden participant, streams the caller's audio to the Krisp AI Caller Detection
API, publishes one result, and leaves.

It doesn't apply a threshold and doesn't act on the call. Your bot or platform receives the
result and decides what to do: drop the call, move it to a cheaper model, or carry on.

> **Status: built, not yet run on a live call.** The detection client is covered by unit tests.
> Against the real API on prod, the client has run the 18 recordings of step 6 of the QA test
> flow in screening mode (2026-12-28): all 18 verdicts were as expected. The rest of the QA set,
> continuous mode and the live tests with a valid key have not been run. The connector and the
> demo bot have not been run in a LiveKit room. See [How to test](#how-to-test).

## What is in this folder

| File | What it is |
|---|---|
| `connector.py` | The connector: a LiveKit agent with no voice session |
| `demo_bot.py` | A sample voice bot that reads the result and drops the call or switches model |
| `Dockerfile` | Container for the connector |
| `.env.example` | All settings, with comments |
| `detect_file.py` | Checks one WAV file with the API, without LiveKit |
| `run_dataset.py` | Runs a labelled set of recordings and compares the results with a saved run |
| `make_test_token.py` | Makes a join token for a browser test: it starts the connector and the demo bot in a new room |
| `dispatch-rule.example.json` | SIP dispatch rule that starts the bot and the connector together |
| `PLAN.md` | The development plan, with what is done and what is open |
| `USAGE.md` | Short usage guide for developers who integrate the connector |
| `QA.md` | Short guide for QA: running the QA test audio and reading the results |

The detection logic itself is `AICallerDetector` in the plugin
(`livekit/plugins/krisp/caller_detection.py`). The connector is the part that knows about rooms.

## How it works

1. A call comes in. The SIP dispatch rule starts your bot and the connector in the same room.
2. The connector joins hidden, publishes no audio, and subscribes only to the SIP caller's audio.
   The bot's audio never reaches it.
3. It streams 16 kHz mono audio to the API in real time, filling any gap with silence.
4. The API usually decides within a few seconds of caller speech. The connector forces a result
   30 s after the first audio if no verdict has arrived.
5. The connector publishes the result and leaves the room.

If anything fails, the result is `unknown` with a reason. The call is never blocked.

## How to test

The tests follow the QA test flow for the API ("AI Caller Detection: test flow"), so a run
through this client can be compared with a QA run made directly against the API, for the same
recordings. There are five levels. Each needs more than the one before.

| Level | What it proves | You need |
|---|---|---|
| 1. Unit tests | The client's protocol, pacing, retry and failure handling | Nothing |
| 2. Live API tests | Flow steps 1 to 6, as far as the client can reach them | `KRISP_API_KEY` |
| 3. One file | A verdict for a recording of your choice | `KRISP_API_KEY`, a WAV file |
| 4. A data set | Flow steps 6 to 14 and 16: verdicts for a labelled set, compared with saved results | `KRISP_API_KEY`, the QA recordings |
| 5. A real call | The connector and bot work in a room | A LiveKit project, a phone number, `KRISP_API_KEY` |

Run levels 1 and 2 from the repository root, after `make install`. Levels 2 to 4 open real
sessions and count against the account's usage. To test another server (stage, plive), set
`KRISP_AICD_URL`.

**1. Unit tests.** No network and no key. They take under a second. Put the file before
`--unit`; the other way round, pytest reads the path as the flag's value and runs every unit
test in the repository.

```bash
uv run pytest tests/test_krisp_caller_detection.py --unit
```

**2. Live API tests.** Each test name starts with the number of its step in the flow.

```bash
export KRISP_API_KEY=...
uv run pytest --plugin krisp tests/test_plugin_krisp_caller_detection_live.py -v
```

| Test | Flow case | Expected | Needs |
|---|---|---|---|
| `test_step01_key_that_does_not_exist_is_refused` | A key that does not exist | `unknown`, error `unauthorized` | Network only |
| `test_step02_start_message_is_accepted` | The client's start message, both modes | Normal end, `unknown`, audio counted at real time | Key |
| `test_step02_customer_data_of_4096_bytes_is_accepted` | Customer data of 4,096 bytes | Accepted | Key |
| `test_step03_frame_size_does_not_change_the_verdict` | Frames of 10, 20 and 200 ms | The same verdict | Key, AI recording |
| `test_step04_pause_near_the_start_gives_the_normal_verdict` | 5 s without audio at the start | `synthetic` or `suspicious` | Key, AI recording |
| `test_step05_end_before_any_audio_is_a_normal_end_with_unknown` | The end before any audio | Normal end, `unknown` | Key |
| `test_step05_short_speech_then_end_is_a_normal_end_with_unknown` | 1.5 s of speech, then the end | Normal end, `unknown` | Key, real recording |
| `test_step05_client_closes_after_3_seconds` | The client closes after 3 s, both modes | No verdict, reason `cancelled` | Key |
| `test_step06_real_voice_is_human` | A real voice | `human` | Key, real recording |
| `test_step06_ai_voice_is_synthetic_or_suspicious` | An AI voice | `synthetic` or `suspicious` | Key, AI recording |
| `test_step07_continuous_gives_the_same_final_verdict_as_screening` | The same call in continuous mode | The same final verdict | Key, AI recording |

The recordings come from `KRISP_AICD_TEST_HUMAN_WAV` and `KRISP_AICD_TEST_SYNTHETIC_WAV`:
16-bit PCM WAV, one voice, at least 15 s of speech, starting with speech. Use files from the QA
"first check" set. Tests that need a recording are skipped without it; the repository carries
none.

**3. One file.** Streams a WAV file in real time, as the connector streams a call, and prints
the result. Run it from this folder, after the install step under [Setup](#setup):

```bash
export KRISP_API_KEY=...
python detect_file.py caller.wav
```

```json
{
  "verdict": "synthetic",
  "synthetic_score": 0.9696,
  "reason": "screening_complete",
  "speech_ms": 3880,
  "audio_ms": 4100,
  "request_id": "9f2c4e1a-7b3d-4c8e-a1f0-2d6b5e8c9a14"
}
```

The exit code is 0 for a verdict, 1 for `unknown` and 2 for a bad file or a missing key. Add
`-v` to see the client's logs. A file is not a phone call: the phone network changes the audio,
so a recording that is detected here can still be missed on a real call, and the reverse.

**4. A data set.** `run_dataset.py` sends a labelled set of recordings through the client,
judges each verdict by the flow's rules, and compares each call with a saved good result. Run
it from this folder.

```bash
export KRISP_API_KEY=...
python run_dataset.py --manifest set.csv --label stage            # one by one
python run_dataset.py --manifest set.csv --mode both --concurrency 10
python run_dataset.py --manifest set.csv --baseline good/results.csv
python run_dataset.py --human real/ --synthetic ai/               # folders, no manifest
```

The manifest is a CSV file. Only `file` is required:

```csv
file,expected,step,mode,id
real/anna.wav,human,7 big labelled set,,
ai/clone-03.wav,synthetic,7 big labelled set,both,
other/hold-music.wav,unknown,11 other sounds,,
ivr/menu.wav,,9 automatic messages,,
```

| Column | Meaning |
|---|---|
| `file` | The recording, relative to the manifest. 16-bit WAV is read directly; other formats are decoded with PyAV |
| `expected` | `human`, `synthetic`, `unknown`, or empty to only write the verdict down |
| `step` | Free text, used to group the report. Use the flow's step |
| `mode` | `screening`, `continuous` or `both`. Overrides `--mode` |
| `id` | Name of the call in the results. Default: the `file` value |

The file list of the QA test audio, `test_audio_list.csv`, is read as it is, so the QA set needs
no manifest of its own. `--list` prints the calls without running them:

```bash
python run_dataset.py --manifest <AICD_test_audio>/test_audio_list.csv --env stage --steps 6
python run_dataset.py --manifest <AICD_test_audio>/test_audio_list.csv --env stage --concurrency 10
python run_dataset.py --manifest <AICD_test_audio>/test_audio_list.csv --step13 --concurrency 10
python run_dataset.py --manifest <AICD_test_audio>/test_audio_list.csv --list
```

| Option | Meaning |
|---|---|
| `--env` | `stage`, `plive` or `prod`, the servers of the flow. `--url` takes any other address |
| `--steps` | Only these steps, for example `6,7,14`. Without it, every step except the protocol file of steps 1 to 5 |
| `--step13` | Only the 25 files marked for step 13 |
| `--only-mode` | Leave out the calls in the other mode |
| `--limit` | Only the first N calls |

From that list the runner also takes the QA note. A call that fails where the note says a wrong
verdict was seen before ("Known bug", "Not new", "open") gets the status `known` and does not
fail the run; a note that says "fixed" gives no such excuse. "human, then synthetic" passes when
the verdicts during a continuous call show `human` and later `synthetic` or `suspicious`. The
whole set is 687 screening calls and 350 continuous calls. The QA audio is for use inside Krisp
only: keep it and the result files out of this repository.

The rules are the flow's. A call expected to be `synthetic` passes on `synthetic` or
`suspicious`. A call expected to be `human` passes on `human` only; `uncertain` fails. A call
that ends with an error fails, whatever was expected. Every failed call is run again alone; if
it then passes, it is reported as `flaky`, not as failed (`--no-rerun` turns this off).

The run writes four files to `--out` (default `aicd-results/<time>`):

| File | Content |
|---|---|
| `results.csv` | One row per call: `id`, `file`, `step`, `mode`, `expected`, `verdict`, `confidence`, `synthetic_score`, `end`, `error`, `speech_ms`, `audio_ms`, `during` (the verdicts during the call, repeats removed), `verdict_count`, `last_verdict_ms`, `request_id`, `seconds`, `status`, `note`, `qa_note` |
| `results.json` | The same, plus every verdict received during the call with its time, and the first attempt of a call that was run again |
| `report.md` | Totals, a table by step and mode, and every difference with its session ID |
| `client.log` | The client's log for the run |

`verdict`, `end` and `error` are the three fields the flow compares. `end` is the API's
`end.reason`; `error` is the API's `error.code`, or a client-side reason such as
`connection_lost`. `confidence` is the API's own value, as a direct API client sees it.

`--baseline` takes a `results.json` or `results.csv` of an earlier run, or any CSV with the
columns `id` (or `file`), `mode`, and some of `verdict`, `end`, `error`. So results saved by
another tool can be the baseline, after an export to those columns. Calls are matched by ID
and mode, then by file name. A call that differs from its saved result fails.

The run also searches its output files for the API key and says so in the report. The exit
code is 0 when every call passed, 1 when a call failed or the key was found, and 2 for bad
input.

To keep results comparable with a direct API run, the runner turns two client features off:
retries, and the 30 s screening deadline. The connector keeps both on.

**How the flow's steps are covered**

| Flow step | Through this client |
|---|---|
| 1. Sign in | A key that does not exist: live test. No key: refused by the client before it connects (unit test). Wrong header format and key in the web address: not reachable, the client always sends the key in the `Authorization` header |
| 2. Start message | Valid start message in both modes, and 4,096 bytes of customer data: live tests. 4,097 bytes: refused by the client (unit test). All invalid start messages: not reachable, the client builds the message itself |
| 3. Audio messages | Frame sizes: live test, and `run_dataset.py --frame-ms`. The frame size is what the client is given; on the wire it always sends 20 ms messages. Oversized, odd-sized and empty messages: not reachable |
| 4. Speed and pauses | A gap at the start: live test. The client sends at real time and fills gaps with silence, so faster-than-real-time audio and the idle error cannot be produced with it |
| 5. End of the call | Live tests. A dropped connection is covered by unit tests only |
| 6 to 9. Verdicts | `run_dataset.py` with the same recordings; two files as live tests |
| 10. Sound quality | `run_dataset.py`, on recordings that QA has already processed (codec, loss, noise). The runner does not degrade audio itself |
| 11. Other sounds | `run_dataset.py`, with `expected` set to `unknown`, to the voice's verdict, or left empty |
| 12. Long call | `run_dataset.py --mode continuous`; the verdicts during the call are in `results.json` |
| 13. Many calls at once | `run_dataset.py --concurrency 10`, then the same set one by one with `--baseline` on the first run. The eleventh call and the crashed client are not covered |
| 14. Known bugs again | `run_dataset.py` with those recordings |
| 15. Dashboard | Not applicable |
| 16. Compare and report | `run_dataset.py`: `--baseline`, the second run of failed calls, the key search and `report.md` |

**5. A real call.** Follow [Setup](#setup), call the number, and work through
[What still needs validating](#what-still-needs-validating).

## Setup

You need a LiveKit project with a SIP trunk and phone number, a Krisp API key for AI Caller
Detection, and Python 3.10 or later.

1. Install. `AICallerDetector` isn't in a released plugin yet, so install the plugin from this
   repository:

   ```bash
   pip install -r requirements.txt
   pip install ../..          # livekit-plugins-krisp, from this repository
   ```

2. Copy `.env.example` to `.env` and fill in `LIVEKIT_URL`, `LIVEKIT_API_KEY`,
   `LIVEKIT_API_SECRET` and `KRISP_API_KEY`.

3. Start the connector and, for the demo, the bot:

   ```bash
   python connector.py dev
   python demo_bot.py dev
   ```

4. Create a dispatch rule that names both agents. `dispatch-rule.example.json` is a starting
   point; check its shape against the current
   [LiveKit dispatch rule docs](https://docs.livekit.io/sip/dispatch-rule/):

   ```bash
   lk sip dispatch create dispatch-rule.example.json
   ```

5. Call the number. The connector logs `caller detection result`, and the bot logs
   `caller detection result received` with the action it took.

To try it without a phone number, set `KRISP_AICD_CALLER_KINDS=sip,standard` and join the room
from a browser. The connector then treats a browser participant as the caller.

### Container

Build from the repository root:

```bash
docker build -f livekit-plugins/livekit-plugins-krisp/examples/caller_detection/Dockerfile \
  -t krisp-caller-detection .
docker run --env-file .env krisp-caller-detection
```

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `LIVEKIT_URL`, `LIVEKIT_API_KEY`, `LIVEKIT_API_SECRET` | required | The LiveKit project the connector runs in |
| `KRISP_API_KEY` | required | Krisp project API key. It stays on this server |
| `KRISP_AICD_URL` | `wss://streaming.krisp.ai/vs/aicd` | API endpoint, for a regional or staging deployment |
| `KRISP_AICD_AGENT_NAME` | `krisp-caller-detection` | Agent name used in the dispatch rule |
| `KRISP_AICD_CALLER_KINDS` | `sip` | Participant kinds treated as the caller: `sip`, `standard` |
| `KRISP_AICD_CALLER_JOIN_TIMEOUT` | `60` | Seconds to wait for the caller before leaving |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | not set | OTLP/HTTP collector. Nothing is exported when it isn't set |
| `OTEL_EXPORTER_OTLP_HEADERS` | not set | Headers for the collector, for example an auth token |
| `OTEL_SERVICE_NAME` | `krisp-caller-detection` | Service name on exported spans |

Demo bot only: `SYNTHETIC_THRESHOLD` (default `0.8`), `ON_SYNTHETIC` (`downgrade` or `drop`),
`DEMO_BOT_PRIMARY_LLM`, `DEMO_BOT_CHEAP_LLM`.

## The result

One result per call, with the same fields in the data message and in OpenTelemetry.

| Field | Meaning |
|---|---|
| `verdict` | `human`, `uncertain`, `suspicious`, `synthetic` or `unknown` |
| `synthetic_score` | 0 to 1, the likelihood that the voice is synthetic. `null` when the verdict is `unknown` |
| `reason` | Why the session ended. See below |
| `speech_ms` | How much caller speech was checked |
| `audio_ms` | How much audio the API received |
| `request_id` | The API's session ID. Give it to Krisp support to find a session |
| `room` | The LiveKit room name |

Apply your threshold to `synthetic_score`. A `null` score means there was no verdict; treat it as
"no information", not as "human".

The score is derived from the API's `confidence`, which means "human" for a `human` verdict and
"synthetic" for the others. The connector reports `1 - confidence` for `human` and `confidence`
otherwise. This is an approximation until the API returns one synthetic score.

**Reasons**

| `reason` | Meaning |
|---|---|
| `screening_complete` | Normal end. The verdict is final |
| `end_of_audio` | The caller left before screening finished. The verdict is the one reached so far |
| `timeout` | No final verdict in time, for example a caller who never spoke |
| `detector_unavailable` | The API could not run detection |
| `connect_failed`, `connection_lost` | The API was unreachable, after one retry |
| `not_configured` | `KRISP_API_KEY` is not set |
| an API error code, such as `invalid_api_key` or `concurrency_limit_exceeded` | The API refused the session |

### Data message

Sent once, reliably, on topic `krisp.caller_detection`, as JSON:

```json
{
  "verdict": "synthetic",
  "synthetic_score": 0.9696,
  "reason": "screening_complete",
  "speech_ms": 3880,
  "audio_ms": 4100,
  "request_id": "9f2c4e1a-7b3d-4c8e-a1f0-2d6b5e8c9a14",
  "room": "call-_+15550100_abc123"
}
```

Reading it in a Python agent:

```python
from livekit.plugins import krisp

def on_data(packet):
    if packet.topic == "krisp.caller_detection":
        result = krisp.CallerDetectionResult.from_dict(json.loads(packet.data))

ctx.room.on("data_received", on_data)   # register before the session starts
```

A data message isn't replayed. A participant that joins after it was sent doesn't receive it.

### OpenTelemetry

When `OTEL_EXPORTER_OTLP_ENDPOINT` is set, the connector exports one span per call named
`krisp.caller_detection`, covering the time from the start of screening to the result. The span
carries one event, `krisp.caller_detection.result`. Both have these attributes:

| Attribute | Type |
|---|---|
| `krisp.caller_detection.verdict` | string |
| `krisp.caller_detection.synthetic_score` | double; absent when the verdict is `unknown` |
| `krisp.caller_detection.reason` | string |
| `krisp.caller_detection.speech_ms` | int |
| `krisp.caller_detection.audio_ms` | int |
| `krisp.caller_detection.request_id` | string; absent if no session started |
| `krisp.caller_detection.mode` | string, `screening` |
| `livekit.room.name` | string |

## Privacy

- No audio is stored. It goes from LiveKit to the Krisp API and nowhere else.
- The connector never logs, exports or sends the SIP participant's identity or `sip.*`
  attributes, which can contain the caller's phone number. The call is identified by room name.
  If your room names contain phone numbers, as the default individual dispatch rule's do, choose
  a room prefix scheme that doesn't.
- The Krisp API key stays on the server that runs the connector.

## What still needs validating

These need a LiveKit project, a phone number and an API key, which weren't available when this
was written.

| Check | Why it matters |
|---|---|
| A hidden agent can publish a data message that the bot receives | Result delivery depends on it. If it can't, the connector has to join visible |
| A SIP call gives clean caller-only audio at 16 kHz | Detection quality depends on it |
| Silence inserted while the sender waits for audio is rare on a real call | The sender keeps a 40 ms cushion. Network jitter above that adds short silent gaps |
| The bot receives the result when it joins late | Data messages aren't replayed |
| Both demo actions work on a live call | `drop` deletes the room; `downgrade` switches the session's model |
| The Docker image builds and runs | Docker wasn't available to test the build |
| 20 calls in a row end with a result or a clear reason | The plan's bar for the connector |
