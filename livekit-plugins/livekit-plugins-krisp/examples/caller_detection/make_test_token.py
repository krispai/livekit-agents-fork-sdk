"""Print a join token for a browser test of the connector, without a phone number.

The token creates a new room and starts the connector and the demo bot in it, the same way
a SIP dispatch rule does for a phone call. Open https://meet.livekit.io, choose "Custom",
and paste your LiveKit URL and the token.

    python make_test_token.py
    python make_test_token.py --no-bot        # the connector only

Needs LIVEKIT_API_KEY and LIVEKIT_API_SECRET (from .env). The connector must run with
KRISP_AICD_CALLER_KINDS=sip,standard, so that it treats a browser participant as the caller.
"""

from __future__ import annotations

import argparse
import os
import time
from datetime import timedelta

from dotenv import load_dotenv

from livekit import api

load_dotenv()


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--room", default=f"aicd-test-{int(time.time())}")
    parser.add_argument("--identity", default="test-caller")
    parser.add_argument("--no-bot", action="store_true", help="don't start the demo bot")
    args = parser.parse_args()

    agents = [os.getenv("KRISP_AICD_AGENT_NAME", "krisp-caller-detection")]
    if not args.no_bot:
        agents.insert(0, os.getenv("DEMO_BOT_AGENT_NAME", "caller-detection-demo-bot"))

    token = (
        api.AccessToken()  # reads LIVEKIT_API_KEY and LIVEKIT_API_SECRET
        .with_identity(args.identity)
        .with_ttl(timedelta(hours=1))
        .with_grants(api.VideoGrants(room_join=True, room=args.room))
        .with_room_config(
            api.RoomConfiguration(agents=[api.RoomAgentDispatch(agent_name=a) for a in agents])
        )
        .to_jwt()
    )
    print(f"room:  {args.room}")
    print(f"url:   {os.getenv('LIVEKIT_URL', '<your LIVEKIT_URL>')}")
    print(f"token: {token}")


if __name__ == "__main__":
    main()
