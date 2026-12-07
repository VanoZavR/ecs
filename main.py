
import asyncio
import hmac
import os
import time

from collections import deque
from contextlib import suppress
from typing import Optional
from urllib.parse import urlencode

from fastapi import (
    FastAPI,
    HTTPException,
    WebSocket,
    WebSocketDisconnect,
)

from fastapi.responses import (
    HTMLResponse,
    Response,
    StreamingResponse,
)


# ==================================================
# CONFIGURATION
# ==================================================

app = FastAPI(
    title="ESP32 Baby Monitor v0.0.8b"
)

SECRET = os.environ.get("STREAM_SECRET", "")

if not SECRET:
    raise RuntimeError("STREAM_SECRET is not configured")

PCM_SIZE = 3200
JPEG_MAX = 32768

AUDIO_TTL = 0.8
FRAME_TTL = 2.0

IDLE_TIMEOUT = 8.0

TYPE_VIDEO = 1
TYPE_AUDIO = 2


# ==================================================
# GLOBAL STATE
# ==================================================

changed = asyncio.Condition()

active = 0
session_counter = 0

last_packet = None

frame = None
frame_time = None
frame_seq = 0

audio_seq = 0

# Limited buffer for HTTP audio clients.
# Never store an unlimited audio backlog.

audio = deque(maxlen=5)


stats = {
    "video_uploads": 0,
    "audio_uploads": 0,
    "audio_bytes": 0,

    "audio_rejected": 0,
    "video_rejected": 0,
    "invalid": 0,

    "audio_gaps": 0,
    "video_gaps": 0,

    "auth_rejected": 0,
    "takeovers": 0,
    "disconnects": 0,
}


# ==================================================
# AUTHORIZATION
# ==================================================

def valid_key(key):

    return bool(key) and hmac.compare_digest(
        key.encode(),
        SECRET.encode()
    )


def auth(key):

    if not valid_key(key):
        raise HTTPException(
            status_code=403,
            detail="Forbidden"
        )


# ==================================================
# HELPERS
# ==================================================

def headers():

    return {
        "Cache-Control":
            "no-store, no-cache, must-revalidate",
        "Pragma": "no-cache",
        "Expires": "0",
    }


def age(timestamp):

    if timestamp is None:
        return None

    return round(
        time.monotonic() - timestamp,
        3
    )


def fresh_frame():

    return (
        active != 0
        and frame is not None
        and frame_time is not None
        and age(frame_time) <= FRAME_TTL
    )


async def close_ws(ws, code=1000):

    with suppress(
        RuntimeError,
        OSError,
        WebSocketDisconnect
    ):

        await ws.close(code=code)


# ==================================================
# UNIFIED MEDIA WEBSOCKET
# ==================================================

@app.websocket("/ws/media")
async def media(ws: WebSocket):

    global active
    global session_counter
    global last_packet

    global frame
    global frame_time
    global frame_seq
    global audio_seq

    # ESP32 sends the secret in a header.
    # Query parameter is supported for Postman testing.

    key = (
        ws.headers.get("x-device-key")
        or ws.query_params.get("key")
    )

    if not valid_key(key):

        stats["auth_rejected"] += 1

        print(
            "WS AUTH REJECTED",
            flush=True
        )

        await ws.close(code=1008)
        return

    await ws.accept()

    # A new authorized connection takes ownership.
    # A stale connection cannot block reconnecting.

    async with changed:

        session_counter += 1
        sid = session_counter

        if active:

            stats["takeovers"] += 1

            print(
                f"WS TAKEOVER {active} -> {sid}",
                flush=True
            )

        active = sid

        frame = None
        frame_time = None
        last_packet = None

        audio.clear()

        changed.notify_all()

    print(
        f"WS CONNECT sid={sid}",
        flush=True
    )

    last_seq = {}

    session_audio = 0
    session_video = 0

    last_report = time.monotonic()

    reason = "disconnect"

    try:

        await asyncio.wait_for(
            ws.send_text("READY"),
            timeout=2
        )

        while True:

            try:

                msg = await asyncio.wait_for(
                    ws.receive(),
                    timeout=IDLE_TIMEOUT
                )

            except asyncio.TimeoutError:

                reason = "idle/superseded"

                await close_ws(ws, 1001)
                break

            if msg["type"] == "websocket.disconnect":
                break

            # Do not accept media from an old session.

            if active != sid:

                reason = "superseded"

                await close_ws(ws)
                break

            data = msg.get("bytes")

            if data is None or len(data) < 5:

                stats["invalid"] += 1
                continue

            kind = data[0]

            seq = int.from_bytes(
                data[1:5],
                "little"
            )

            body = data[5:]

            # Validate JPEG.

            if kind == TYPE_VIDEO:

                if not (
                    4 <= len(body) <= JPEG_MAX
                    and body[:2] == b"\xff\xd8"
                    and body[-2:] == b"\xff\xd9"
                ):

                    stats["video_rejected"] += 1
                    continue

            # Validate PCM.

            elif kind == TYPE_AUDIO:

                if len(body) != PCM_SIZE:

                    stats["audio_rejected"] += 1
                    continue

            else:

                stats["invalid"] += 1
                continue

            async with changed:

                # Recheck ownership after acquiring lock.

                if active != sid:
                    continue

                # Check packet sequence.

                prev = last_seq.get(kind)

                if prev is not None:

                    step = (seq - prev) & 0xffffffff

                    if step == 0 or step >= 0x80000000:

                        stats["invalid"] += 1
                        continue

                    gap_name = (
                        "video_gaps"
                        if kind == TYPE_VIDEO
                        else "audio_gaps"
                    )

                    stats[gap_name] += step - 1

                last_seq[kind] = seq

                now = time.monotonic()

                last_packet = now

                # Store latest JPEG.

                if kind == TYPE_VIDEO:

                    frame = body
                    frame_time = now

                    frame_seq += 1

                    stats["video_uploads"] += 1
                    session_video += 1

                # Store fresh PCM.

                else:

                    audio_seq += 1

                    audio.append(
                        (audio_seq, now, body)
                    )

                    stats["audio_uploads"] += 1
                    stats["audio_bytes"] += len(body)

                    session_audio += 1

                changed.notify_all()

            # Application-level acknowledgement.
            # Not required before the next packet.

            if now - last_report >= 5:

                last_report = now

                print(
                    f"WS DATA sid={sid} "
                    f"audio={session_audio} "
                    f"video={session_video}",
                    flush=True
                )

                await asyncio.wait_for(
                    ws.send_text(
                        f"ACK {session_audio} {session_video}"
                    ),
                    timeout=2
                )

    except (
        WebSocketDisconnect,
        OSError,
        RuntimeError,
        asyncio.TimeoutError
    ) as exc:

        reason = type(exc).__name__

        await close_ws(ws, 1011)

    finally:

        async with changed:

            # Old sessions cannot clear new session data.

            if active == sid:

                active = 0

                frame = None
                frame_time = None
                last_packet = None

                audio.clear()

                changed.notify_all()

            stats["disconnects"] += 1

        print(
            f"WS END sid={sid} reason={reason}",
            flush=True
        )


# ==================================================
# HEALTH CHECK
# ==================================================

@app.get("/health")
async def health():

    return {
        "status": "ok",
        "service": "ESP32 Video + Audio Baby Monitor"
    }


# ==================================================
# STATUS
# ==================================================

def status_data():

    return {

        "server": "online",

        "device_connected": bool(active),

        "session": active,

        "last_packet_seconds_ago":
            age(last_packet),

        "has_frame": fresh_frame(),

        "frame_size_bytes":
            len(frame) if fresh_frame() else 0,

        "last_frame_seconds_ago":
            age(frame_time),

        "last_audio_seconds_ago":
            age(audio[-1][1]) if audio else None,

        **stats,

        "audio_packets":
            stats["audio_uploads"],

        "audio_sample_rate_hz": 8000,

        "sample_rate": 8000,

        "packet_size": PCM_SIZE,

        "talk_uploads": 0,
        "talk_queue": 0,
        "talk_dropped": 0,

        "talk_enabled": False,
    }


@app.get("/status")
@app.get("/ws/status")
async def status(
    key: Optional[str] = None
):

    auth(key)

    return status_data()


# ==================================================
# HTTP AUDIO COMPATIBILITY
# ==================================================

@app.get("/audio")
async def get_audio(
    after: int = 0,
    key: Optional[str] = None
):

    auth(key)

    async with changed:

        # When playback starts, wait for NEW audio.
        # Never replay a previously stored packet.

        cursor = (
            audio_seq
            if after <= 0 or after > audio_seq
            else after
        )

        def pick():

            if not active:
                return None

            now = time.monotonic()

            return next(
                (
                    p for p in audio
                    if p[0] > cursor
                    and now - p[1] <= AUDIO_TTL
                ),
                None
            )

        try:

            await asyncio.wait_for(

                changed.wait_for(
                    lambda: pick() is not None
                ),

                timeout=12
            )

        except asyncio.TimeoutError:

            return Response(
                status_code=204,
                headers=headers()
            )

        packet = pick()

        if packet is None:

            return Response(
                status_code=204,
                headers=headers()
            )

        seq, _, body = packet

    return Response(

        content=body,

        media_type="application/octet-stream",

        headers={
            **headers(),
            "X-Audio-Sequence": str(seq),
            "X-Audio-Sample-Rate": "8000",
            "X-Audio-Format": "s16le-mono",
        }

    )


# ==================================================
# SNAPSHOT
# ==================================================

@app.get("/snapshot")
async def snapshot(
    key: Optional[str] = None
):

    auth(key)

    if not fresh_frame():

        raise HTTPException(
            status_code=404,
            detail="No fresh frame"
        )

    return Response(
        content=frame,
        media_type="image/jpeg",
        headers=headers()
    )


# ==================================================
# MJPEG GENERATOR
# ==================================================

async def frames():

    seen = -1

    while True:

        async with changed:

            await changed.wait_for(

                lambda:
                    fresh_frame()
                    and frame_seq != seen

            )

            data = frame

            seen = frame_seq

        yield (

            b"--frame\r\n"

            b"Content-Type: image/jpeg\r\n"

            b"Content-Length: "

            + str(len(data)).encode()

            + b"\r\n\r\n"

            + data

            + b"\r\n"

        )


@app.get("/stream")
async def stream(
    key: Optional[str] = None
):

    auth(key)

    return StreamingResponse(

        frames(),

        media_type=(
            "multipart/x-mixed-replace; boundary=frame"
        ),

        headers={
            **headers(),
            "X-Accel-Buffering": "no",
        }

    )


# ==================================================
# DISABLE LEGACY UPLOADS
# ==================================================

@app.post("/upload")
@app.post("/audio")
async def legacy_upload(
    key: Optional[str] = None
):

    auth(key)

    raise HTTPException(
        status_code=409,
        detail="Use /ws/media"
    )


# ==================================================
# TALKBACK TEMPORARILY DISABLED
# ==================================================

@app.post("/talk")
@app.get("/talk")
async def talk(
    key: Optional[str] = None
):

    auth(key)

    raise HTTPException(
        status_code=503,
        detail="Talkback disabled during integration"
    )


# ==================================================
# BASIC BROWSER VIDEO TEST
# ==================================================

@app.get("/", response_class=HTMLResponse)
async def index(
    key: Optional[str] = None
):

    auth(key)

    url = "/stream?" + urlencode({
        "key": key
    })

    return HTMLResponse(

        f'<meta name="viewport" '
        f'content="width=device-width">'

        f'<body style="background:#111;color:white">'

        f'<h2>Baby Monitor v0.0.8b</h2>'

        f'<img style="width:100%;max-width:640px" '
        f'src="{url}">'

        f'<p>Video diagnostic view</p>'

        f'</body>',

        headers=headers()

    )
