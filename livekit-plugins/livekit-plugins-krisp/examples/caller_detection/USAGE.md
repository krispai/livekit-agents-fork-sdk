# Krisp AI Caller Detection for LiveKit: usage guide

The connector joins your LiveKit call as a hidden participant, listens to the caller for a few
seconds, and tells your bot whether the voice is a real person or an AI voice. Your bot applies
its own threshold and decides what to do: drop the call, switch to a cheaper model, or carry on.
The connector never acts on the call itself.

> **Preview.** Detection through this client is verified against the Krisp API. The connector
> has not yet been verified on a live phone call.

## 1. What you need

- A LiveKit project with a SIP trunk and a phone number
- A Krisp API key enabled for AI Caller Detection
- Python 3.10 or later

## 2. Install and start

From this folder:

```bash
pip install -r requirements.txt
pip install ../..                 # the Krisp plugin, from this repository
cp .env.example .env              # then fill in the four values below
python connector.py start         # "dev" instead of "start" while developing
```

| Variable | Value |
|---|---|
| `LIVEKIT_URL`, `LIVEKIT_API_KEY`, `LIVEKIT_API_SECRET` | Your LiveKit project |
| `KRISP_API_KEY` | Your Krisp API key. It stays on this server |

Optional: `KRISP_AICD_URL` selects another API endpoint (for example a regional one), and
`KRISP_AICD_CALLER_KINDS=sip,standard` lets you test from a browser without a phone number.

## 3. Add the connector to your calls

Name the connector's agent, `krisp-caller-detection`, next to your own bot in the SIP dispatch
rule. LiveKit then starts both for every call:

```json
"roomConfig": {
  "agents": [
    { "agentName": "your-voice-bot" },
    { "agentName": "krisp-caller-detection" }
  ]
}
```

`dispatch-rule.example.json` is a complete rule. Create it with
`lk sip dispatch create dispatch-rule.example.json`.

## 4. Read the result in your bot

The connector sends one JSON data message per call, on the topic `krisp.caller_detection`,
usually 4 to 6 seconds after the caller starts to speak. Then it leaves the room.

```python
import json
from livekit.plugins import krisp

THRESHOLD = 0.8  # yours to choose

def on_data(packet):
    if packet.topic != "krisp.caller_detection":
        return
    result = krisp.CallerDetectionResult.from_dict(json.loads(packet.data))
    if result.synthetic_score is None:
        return                      # no verdict: no information, not "human"
    if result.synthetic_score >= THRESHOLD:
        ...                         # drop the call, or switch to a cheaper model

ctx.room.on("data_received", on_data)   # register before your session starts
```

A bot in another language reads the same JSON. `demo_bot.py` is a complete bot that does both
actions.

```json
{
  "verdict": "synthetic",
  "synthetic_score": 0.9729,
  "reason": "screening_complete",
  "speech_ms": 3920,
  "audio_ms": 6200,
  "request_id": "9f2c4e1a-7b3d-4c8e-a1f0-2d6b5e8c9a14",
  "room": "call-abc123"
}
```

| Field | Meaning |
|---|---|
| `verdict` | `human`, `uncertain`, `suspicious`, `synthetic`, or `unknown` when nothing was decided |
| `synthetic_score` | 0 to 1: how likely the voice is synthetic. `null` when the verdict is `unknown`. Apply your threshold to this field |
| `reason` | Why the session ended. See the table below |
| `speech_ms`, `audio_ms` | Speech that was checked, and audio that was received |
| `request_id` | Session ID. Give it to Krisp support when you report a call |
| `room` | The LiveKit room name |

| `reason` | Meaning | What to do |
|---|---|---|
| `screening_complete` | Normal end, the verdict is final | Apply your threshold |
| `end_of_audio` | The caller left before screening finished | Use the score if there is one |
| `timeout` | No verdict within 30 s, for example a silent caller | Carry on with the call |
| `connect_failed`, `connection_lost`, `detector_unavailable` | The API could not be reached or could not run, after one retry | Carry on with the call |
| `not_configured`, `unauthorized`, `invalid_api_key` | The key is missing or wrong | Fix the key |
| `concurrency_limit_exceeded`, `balance_exhausted` | An account limit was reached | Contact Krisp |

A result always arrives, and a detection failure never blocks or ends the call.

## 5. OpenTelemetry (optional)

Set `OTEL_EXPORTER_OTLP_ENDPOINT` (OTLP over HTTP), and `OTEL_EXPORTER_OTLP_HEADERS` if your
collector needs them. The connector then exports one span per call, `krisp.caller_detection`,
with one event, `krisp.caller_detection.result`. Both carry the result fields as attributes:
`krisp.caller_detection.verdict`, `.synthetic_score`, `.reason`, `.speech_ms`, `.audio_ms`,
`.request_id` and `.mode`, plus `livekit.room.name`.

## 6. Check your setup

Before the first call, check your key and network with one recording (16-bit WAV, one voice):

```bash
python detect_file.py caller.wav
```

It prints the same result JSON. Then call your number: the connector logs
`caller detection result` for every call.

## 7. Good to know

- **Register your handler early.** A data message is not replayed, so a bot that joins after
  the result was sent does not receive it.
- **One result per call.** The connector screens the start of the call and then leaves.
- **Privacy.** No audio is stored. The connector does not log or send the caller's phone number
  or SIP identity; a call is identified by its room name, so keep phone numbers out of your
  room names.
- **Run it as a container** with the `Dockerfile` in this folder, built from the repository root.
- **More detail** on every setting and field is in `README.md`.
