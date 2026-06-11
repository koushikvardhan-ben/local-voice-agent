#
# Trigger an OUTBOUND call: Twilio rings your mobile, and when you answer it
# connects you to Kiran (the bot running locally, exposed via ngrok).
#
# Usage:
#   uv run python make_call.py +91XXXXXXXXXX
#   uv run python make_call.py +91XXXXXXXXXX https://your-host.ngrok-free.dev/
#
# Reads TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_PHONE_NUMBER from .env.
# No extra dependencies — uses the Twilio REST API directly.
#

import base64
import json
import os
import sys
import urllib.parse
import urllib.request

from dotenv import load_dotenv

load_dotenv(override=True)

# Default public URL = your reserved ngrok domain. Override via the 2nd argument.
DEFAULT_PUBLIC_URL = "https://hurray-banister-educator.ngrok-free.dev/"


def main():
    if len(sys.argv) < 2:
        print("Usage: uv run python make_call.py +91XXXXXXXXXX [https://host/]")
        sys.exit(1)

    to_number = sys.argv[1]
    public_url = sys.argv[2] if len(sys.argv) > 2 else DEFAULT_PUBLIC_URL

    account_sid = os.getenv("TWILIO_ACCOUNT_SID")
    auth_token = os.getenv("TWILIO_AUTH_TOKEN")
    from_number = os.getenv("TWILIO_PHONE_NUMBER")

    missing = [
        name
        for name, val in [
            ("TWILIO_ACCOUNT_SID", account_sid),
            ("TWILIO_AUTH_TOKEN", auth_token),
            ("TWILIO_PHONE_NUMBER", from_number),
        ]
        if not val
    ]
    if missing:
        print(f"Missing in .env: {', '.join(missing)}")
        sys.exit(1)

    # Twilio will POST to this URL when the callee answers; our bot's runner
    # serves the <Connect><Stream> TwiML at POST / and streams audio to Kiran.
    payload = urllib.parse.urlencode(
        {"To": to_number, "From": from_number, "Url": public_url}
    ).encode()

    api = f"https://api.twilio.com/2010-04-01/Accounts/{account_sid}/Calls.json"
    req = urllib.request.Request(api, data=payload)
    creds = base64.b64encode(f"{account_sid}:{auth_token}".encode()).decode()
    req.add_header("Authorization", f"Basic {creds}")

    print(f"Calling {to_number} from {from_number} ...")
    print(f"TwiML URL: {public_url}")
    try:
        with urllib.request.urlopen(req) as resp:
            data = json.load(resp)
            print(f"Call created. SID: {data.get('sid')}  status: {data.get('status')}")
            print("Answer your phone — Kiran will start talking.")
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"Twilio error {e.code}:")
        print(body)
        print(
            "\nCommon causes:\n"
            "  - Trial account: the 'To' number must be VERIFIED "
            "(Console > Phone Numbers > Verified Caller IDs).\n"
            "  - India calling not enabled: Console > Voice > Geo Permissions > "
            "enable India.\n"
            "  - TWILIO_PHONE_NUMBER must be your Twilio number in E.164, e.g. +12025550123."
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
