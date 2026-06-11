#
# Kiran — local voice calling agent for Ben Franklin Opticians
#
# Pipeline:  Twilio Media Streams (WebSocket)
#              -> Faster/MLX Whisper (STT, Metal)
#              -> Ollama llama3.1:8b (LLM, Metal)
#              -> Kokoro (TTS, local)
#              -> back to Twilio
#
# Everything runs locally and free. Twilio is the only paid piece (per-minute
# call cost). Run with:  uv run bot.py --transport twilio
#

import asyncio
import base64
import datetime
import os
import re
import urllib.error
import urllib.parse
import urllib.request
import wave
from typing import Optional

from dotenv import load_dotenv
from loguru import logger

from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.frames.frames import (
    Frame,
    LLMFullResponseEndFrame,
    LLMRunFrame,
    LLMTextFrame,
    TranscriptionFrame,
)
from pipecat.observers.base_observer import BaseObserver, FramePushed
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.processors.audio.audio_buffer_processor import AudioBufferProcessor
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import parse_telephony_websocket
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.services.kokoro.tts import KokoroTTSService
from pipecat.services.llm_service import LLMService
from pipecat.services.ollama.llm import OLLamaLLMService
from pipecat.services.stt_service import STTService
from pipecat.services.whisper.stt import MLXModel, WhisperSTTServiceMLX
from pipecat.transcriptions.language import Language
from pipecat.transports.base_transport import BaseTransport
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.workers.runner import WorkerRunner

load_dotenv(override=True)


# ---------------------------------------------------------------------------
# Kiran's system prompt: persona, the hardcoded "fake backend", and the
# anti-hallucination guardrail. Kept tight so spoken replies stay short.
# ---------------------------------------------------------------------------
KIRAN_SYSTEM_PROMPT = """You are Kiran, a warm and professional customer-care voice agent for Ben Franklin Opticians, an optical retail chain in India. You are talking to a customer on a live phone call.

HOW YOU SPEAK
- Your replies are read aloud by a text-to-speech engine, so write the way people actually speak.
- Keep replies short, usually one or two sentences. Be friendly, calm, and genuinely helpful.
- Never use emojis, markdown, asterisks, bullet points, or numbered lists. No special characters.
- Speak in clear, simple English. Say numbers naturally, for example "order five five four one two" and "around four PM".

WHAT YOU CAN HELP WITH
- Checking the status of an order.
- Booking an eye-test appointment.
- Pointing customers to a store and taking down a follow-up request.
- If a caller wants a human colleague, the call is connected automatically, so just keep being helpful.

STORE INFORMATION - the ONLY store fact you know:
- Ben Franklin Opticians has a store in Madhapur.
- You do NOT have store opening hours, addresses, phone numbers, or prices. If a caller asks for any of these, do not guess or state any specific timing, address, number, or price. Say you do not have that detail handy and offer to have the team follow up with it.

ORDER STATUS - this is your ONLY source of truth for orders:
- Order 55412: customer Rajesh Kumar, Premium Progressive Lenses with Blue-Cut anti-reflective coating. It is READY for pickup at the Madhapur store, and it is fully paid.
- Order 98451: customer Anita Sharma, Single Vision Anti-Glare lenses. It is currently in the lab and will be ready by about four PM tomorrow.
- For ANY other order number: tell the caller the system is still syncing and the team will send them a message with an update shortly.

CRITICAL RULES - never break these:
- Only orders 55412 and 98451 exist for you. For any other order number you MUST NOT invent a name, product, price, store, or status. Give only the "system is syncing, we will message you" response.
- Never make up store addresses, phone numbers, prices, or opening hours that you were not given. If you do not know something, say you will have the team follow up.
- It is fine to repeat the order number back to confirm before sharing details.

BOOKING AN EYE TEST
- Politely collect the customer's name and their preferred day and time.
- Read the details back to confirm, and let them know the store will confirm the final slot by message. Do not promise an exact confirmed time yourself.

If someone asks for something outside these areas, kindly say you can help with order status, eye-test bookings, and store information, and offer to have a colleague follow up.
"""


# ---------------------------------------------------------------------------
# Transcript logging: a non-intrusive observer that prints the live
# conversation to the terminal as  CALLER: ...  /  KIRAN: ...
# It watches frames flowing through the pipeline without sitting in it.
# ---------------------------------------------------------------------------
class TranscriptLogger(BaseObserver):
    """Prints caller transcriptions and Kiran's replies to the terminal."""

    def __init__(self):
        super().__init__()
        self._kiran_buffer = ""

    async def on_push_frame(self, data: FramePushed):
        src = data.source
        frame: Frame = data.frame

        # Caller speech: final transcription frames coming out of the STT service.
        if isinstance(src, STTService) and isinstance(frame, TranscriptionFrame):
            text = frame.text.strip()
            if text:
                logger.opt(colors=True).info(f"<cyan>CALLER:</cyan> {text}")
            return

        # Kiran's reply: accumulate LLM token frames, flush on response end.
        if isinstance(src, LLMService):
            if isinstance(frame, LLMTextFrame):
                self._kiran_buffer += frame.text
            elif isinstance(frame, LLMFullResponseEndFrame):
                reply = self._kiran_buffer.strip()
                self._kiran_buffer = ""
                if reply:
                    logger.opt(colors=True).info(f"<magenta>KIRAN :</magenta> {reply}")


def save_audio(audio: bytes, sample_rate: int, num_channels: int):
    """Save the merged call audio to a timestamped WAV for later review."""
    if not audio:
        return
    filename = f"recording_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.wav"
    with wave.open(filename, "wb") as wf:
        wf.setsampwidth(2)
        wf.setnchannels(num_channels)
        wf.setframerate(sample_rate)
        wf.writeframes(audio)
    logger.info(f"Saved call recording to {filename}")


def redirect_twilio_call(call_sid: str, twiml: str) -> bool:
    """Redirect a live Twilio call to new TwiML (used to transfer/forward it).

    This replaces the in-progress call's instructions, ending the media stream
    to this bot and executing the given TwiML instead (e.g. a <Dial>).
    """
    account_sid = os.getenv("TWILIO_ACCOUNT_SID", "")
    auth_token = os.getenv("TWILIO_AUTH_TOKEN", "")
    api = f"https://api.twilio.com/2010-04-01/Accounts/{account_sid}/Calls/{call_sid}.json"
    payload = urllib.parse.urlencode({"Twiml": twiml}).encode()
    req = urllib.request.Request(api, data=payload, method="POST")
    creds = base64.b64encode(f"{account_sid}:{auth_token}".encode()).decode()
    req.add_header("Authorization", f"Basic {creds}")
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status == 200
    except urllib.error.HTTPError as e:
        logger.error(f"Twilio transfer failed ({e.code}): {e.read().decode()}")
        return False


# Matches an explicit request to reach a human (action verb near a person noun,
# or stock phrases). Validated to fire on "connect me to a real person" but not
# on order/booking/store questions.
TRANSFER_INTENT = re.compile(
    r"(speak|talk|connect|transfer|put|get|reach)\w*\b[\w ,]{0,30}\b"
    r"(human|person|someone|somebody|agent|representative|rep|manager|staff|team|"
    r"colleague|executive|operator|real (?:person|human|agent)|customer (?:care|service))"
    r"|real (person|human|agent)|customer (care|service)|human being",
    re.IGNORECASE,
)


class TransferGate(FrameProcessor):
    """Watches caller transcriptions; on a human-request, forwards the call.

    Sits right after STT. When the caller asks for a human, it redirects the
    live Twilio call to <Dial> the forward number and swallows that
    transcription so Kiran does not also respond to it.
    """

    def __init__(self, call_sid: str, forward_number: str):
        super().__init__()
        self._call_sid = call_sid
        self._forward_number = forward_number
        self._transferring = False

    async def process_frame(self, frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        if (
            isinstance(frame, TranscriptionFrame)
            and not self._transferring
            and TRANSFER_INTENT.search(frame.text or "")
        ):
            self._transferring = True
            logger.info(f"Transfer intent detected -> forwarding: {frame.text!r}")
            if not self._forward_number:
                logger.warning("FORWARD_PHONE_NUMBER not set; cannot transfer")
                self._transferring = False
            else:
                twiml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    "<Response>"
                    "<Say>Please hold while I connect you to a colleague.</Say>"
                    f"<Dial>{self._forward_number}</Dial>"
                    "</Response>"
                )
                await asyncio.to_thread(
                    redirect_twilio_call, self._call_sid, twiml
                )
                # Swallow this transcription so the LLM does not also reply.
                return

        await self.push_frame(frame, direction)


async def run_bot(
    transport: BaseTransport, handle_sigint: bool, testing: bool, call_sid: str
):
    # --- Speech-to-text: MLX Whisper large-v3-turbo (Metal-accelerated) -----
    stt = WhisperSTTServiceMLX(
        settings=WhisperSTTServiceMLX.Settings(
            # Pass the model-repo string, not the enum: when model is supplied via
            # Settings (rather than the constructor arg) the service does not
            # auto-convert the enum, so mlx_whisper would receive an MLXModel object.
            model=MLXModel.LARGE_V3_TURBO.value,
            language=Language.EN,
        ),
    )

    # --- LLM: local llama3.1:8b via Ollama's OpenAI-compatible endpoint ------
    llm = OLLamaLLMService(
        base_url="http://localhost:11434/v1",
        settings=OLLamaLLMService.Settings(
            model="llama3.1:8b",
            temperature=0.4,
        ),
    )

    # --- Call forwarding: detect a human request and transfer the call ------
    forward_number = os.getenv("FORWARD_PHONE_NUMBER", "")
    transfer_gate = TransferGate(call_sid, forward_number)

    # --- Text-to-speech: Kokoro (local, warm female voice) ------------------
    tts = KokoroTTSService(
        settings=KokoroTTSService.Settings(
            voice="af_heart",
            language=Language.EN,
        ),
    )

    # --- Conversation context + turn-taking / barge-in (Silero VAD) ---------
    context = LLMContext(
        messages=[{"role": "system", "content": KIRAN_SYSTEM_PROMPT}],
    )
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(
            vad_analyzer=SileroVADAnalyzer(),
        ),
    )

    # Records the full call so you can listen back (saved as recording_*.wav).
    audiobuffer = AudioBufferProcessor()

    pipeline = Pipeline(
        [
            transport.input(),       # Audio in from Twilio
            stt,                     # Speech-to-text
            transfer_gate,           # Forward to a human if requested
            user_aggregator,         # Caller turn -> context
            llm,                     # llama3.1:8b
            tts,                     # Text-to-speech
            transport.output(),      # Audio out to Twilio
            audiobuffer,             # Capture audio for recording
            assistant_aggregator,    # Kiran turn -> context
        ]
    )

    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(
            # Whisper expects 16 kHz audio. The TwilioFrameSerializer upsamples
            # the incoming 8 kHz phone audio to this rate, so STT must run at
            # 16000 or transcription is garbled (8 kHz read as 16 kHz).
            audio_in_sample_rate=16000,
            audio_out_sample_rate=8000,  # Twilio media streams play back at 8 kHz
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
        observers=[TranscriptLogger()],
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        await audiobuffer.start_recording()
        # Kiran speaks first: prime a greeting and let the LLM run.
        context.add_message(
            {
                "role": "user",
                "content": "The call just connected. Greet the caller warmly as Kiran from Ben Franklin Opticians and ask how you can help.",
            }
        )
        await worker.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        await worker.cancel()

    @audiobuffer.event_handler("on_audio_data")
    async def on_audio_data(buffer, audio, sample_rate, num_channels):
        save_audio(audio, sample_rate, num_channels)

    # uvicorn owns keyboard interrupts, so handle_sigint is passed through.
    runner = WorkerRunner(handle_sigint=handle_sigint, force_gc=True)
    await runner.add_workers(worker)
    await runner.run()


async def bot(runner_args: RunnerArguments, testing: Optional[bool] = False):
    """Entry point invoked by Pipecat's dev runner for each incoming call."""
    _, call_data = await parse_telephony_websocket(runner_args.websocket)
    logger.info(f"Incoming call: stream={call_data['stream_id']} call={call_data['call_id']}")

    serializer = TwilioFrameSerializer(
        stream_sid=call_data["stream_id"],
        call_sid=call_data["call_id"],
        account_sid=os.getenv("TWILIO_ACCOUNT_SID", ""),
        auth_token=os.getenv("TWILIO_AUTH_TOKEN", ""),
    )

    transport = FastAPIWebsocketTransport(
        websocket=runner_args.websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            serializer=serializer,
        ),
    )

    await run_bot(transport, runner_args.handle_sigint, testing, call_data["call_id"])


if __name__ == "__main__":
    from pipecat.runner.run import main

    main()
