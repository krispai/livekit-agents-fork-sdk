# AI Caller Detection through the LiveKit client: guide for QA

Use this to run the test audio of the API test flow through the LiveKit client, and to compare
the results with your direct API runs. The runner reads `test_audio_list.csv` as it is and uses
the flow's rules: an AI voice passes on `synthetic` or `suspicious`, a real voice on `human`
only, and any error fails the call.

## Set up once

From the repository root:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e livekit-agents -e livekit-plugins/livekit-plugins-krisp
pip install pytest pytest-asyncio   # only for the live tests at the end
cd livekit-plugins/livekit-plugins-krisp/examples/caller_detection
export KRISP_API_KEY=...          # never in a file or a chat
LIST=<path to>/AICD_test_audio/test_audio_list.csv
```

Every call uses paid minutes and is sent at real time. A key runs at most 10 calls at once.

## Run

| Goal | Command |
|---|---|
| See what would run, without sending | `python run_dataset.py --manifest $LIST --list` |
| Sanity check: step 6, 18 calls, about 2 minutes | `python run_dataset.py --manifest $LIST --env stage --steps 6 --concurrency 5` |
| Chosen steps | `... --env stage --steps 7,8 --concurrency 10` |
| Everything: 687 screening and 350 continuous calls | `... --env stage --concurrency 10` |
| One mode only | add `--only-mode screening` or `--only-mode continuous` |
| Step 13: 25 files at once, then one by one | `... --step13 --concurrency 10 --out run13a`, then `... --step13 --baseline run13a/results.csv` |
| Step 3: frame sizes | `... --steps 6 --frame-ms 10`, then `--frame-ms 200 --baseline <first run>/results.csv` |
| Compare with a saved good run | add `--baseline <saved>/results.csv` |

`--env` is `stage`, `plive` or `prod`. `--out` names the output folder; the default is
`aicd-results/<time>`. The file of steps 1 to 5 is left out unless `--steps 1-5` names it.

## Read the results

The run prints one line per call and writes four files:

| File | Use |
|---|---|
| `report.md` | Totals, a table by step and mode, and every difference with its session ID |
| `results.csv` | One row per call. Compare `verdict`, `end` and `error` with your direct run. `during` shows the verdicts during a continuous call, for example `human>synthetic` |
| `results.json` | The same, plus every verdict with its time |
| `client.log` | The client's log |

| Status | Meaning |
|---|---|
| `pass` | The expected verdict |
| `fail` | A wrong verdict, an error, or a difference from the baseline. It also failed when run again alone |
| `known` | A wrong verdict where your note in the list says "Known bug", "Not new" or "open". A note with "fixed" gives no excuse |
| `flaky` | Failed, then passed when run again alone |
| `recorded` | Nothing was expected ("no fixed answer"); the verdict is written down |

"human, then synthetic" passes when `during` shows `human` and later `synthetic` or
`suspicious`. The exit code is 0 with no `fail`, and 1 otherwise. The report also says if the API
key was found in any output file; it must say "not found".

A baseline can be a `results.csv` of this runner, or any CSV with the columns `id` or `file`,
`mode`, `verdict`, `end`, `error`.

## What differs from a direct API run

- The client always sends a valid start message and 20 ms messages at real time, and it sends
  silence when it has no audio. So the invalid-message cases, the faster-than-real-time cases and
  the idle error of steps 2 to 4 cannot be produced with it. Test those directly.
- The runner turns off the client's retry and its 30 s screening deadline, so one row is one
  API session.
- An API error appears in `error` and the verdict is `unknown`. The client's own failures are
  `connect_failed`, `connection_lost`, `timeout` and `client_error`.
- The audio is the same bytes as in your run: 16 kHz mono files are not resampled.

The protocol cases that the client can reach are separate live tests, named by flow step:

```bash
export KRISP_AICD_URL=wss://stage.streaming.krisp.ai/vs/aicd
export KRISP_AICD_TEST_SYNTHETIC_WAV=<AICD_test_audio>/01-05_talk_to_the_API/ai_voice_for_protocol_cases.wav
export KRISP_AICD_TEST_HUMAN_WAV=<AICD_test_audio>/06_first_check/full_quality/real_person_1.wav
python -m pytest --plugin krisp tests/test_plugin_krisp_caller_detection_live.py -v   # from the repository root
```

## Not covered here

The connector in a LiveKit room on a real phone call, the dashboard (step 15), the eleventh
call and the crashed client of step 13. Keep the test audio and the result files out of the
repository: the audio is for use inside Krisp only.

Status on 2026-12-28: step 6 was run on prod in screening mode, 18 of 18 as expected. Nothing
else of the set has been run through this client.
