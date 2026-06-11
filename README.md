# Local Voice Agent

A local voice calling assistant for Ben Franklin Opticians.
The agent answers incoming Twilio calls, handles order-status lookups, eye-test bookings, and store information, all using local AI models on Mac.

## Project overview

- `bot.py`: main Twilio media stream handler and voice agent logic.
- `make_call.py`: helper for making calls or testing the flow.
- `pyproject.toml`: project metadata and dependencies.
- `.env.example`: environment variable template.

## Features

- Twilio Media Streams via WebSocket
- Local speech-to-text with MLX Whisper
- Local LLM responses using Ollama (`llama3.1:8b`)
- Local text-to-speech with Kokoro
- Order status and booking workflows
- Call forwarding support for live agent handoff

## Requirements

- Python 3.12
- `uv` CLI for running the app
- `ngrok` for exposing a local webhook to Twilio
- Ollama installed and running with `llama3.1:8b`
- Twilio account with a phone number configured for Voice

## Setup

1. Clone the repository and create a Python virtual environment.

```bash
python -m venv .venv
source .venv/bin/activate
```

2. Install dependencies.

```bash
uv sync
```

3. Copy the environment file and set required values.

```bash
cp .env.example .env
```

4. Edit `.env` and add:

```bash
TWILIO_ACCOUNT_SID=your_account_sid
TWILIO_AUTH_TOKEN=your_auth_token
FORWARD_PHONE_NUMBER=+1234567890
```

## Run the application

1. Start Ollama if not already running.

```bash
ollama ps
# if empty
ollama serve
```

2. Start the bot.

```bash
uv run python bot.py --transport twilio --proxy YOUR_NGROK_HOST.ngrok-free.app
```

3. Start ngrok in another terminal.

```bash
ngrok http 7860
```

4. Use the printed `https://...ngrok-free.app` URL for Twilio voice webhook configuration.

## Twilio configuration

In the Twilio Console, configure your phone number's Voice URL:

- "A call comes in" = Webhook
- URL = `https://YOUR_NGROK_HOST.ngrok-free.app/`
- Method = POST

## Notes

- Keep `.env` out of source control. This repository ignores it.
- Local recordings and Python build artifacts are ignored.
- If the ngrok host changes, update the `--proxy` value and the Twilio webhook.

## Recommended `.gitignore`

This repo already includes a `.gitignore` that excludes local build artifacts, virtual environments, secrets, and temporary files.

## License

Use as provided. Update licensing details here if needed.
