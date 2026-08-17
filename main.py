import os
import time
import asyncio
import threading

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import (
    Response,
    StreamingResponse,
    HTMLResponse,
)

app = FastAPI(title="ESP32 Camera Relay")

# НАСТРОЙКИ

STREAM_SECRET = os.getenv("STREAM_SECRET", "change_me")

MAX_FRAME_SIZE = 2 * 1024 * 1024

# ПОСЛЕДНИЙ КАДР

latest_frame = None
latest_frame_time = 0.0

frame_lock = threading.Lock()

# ПРОВЕРКА КЛЮЧА

def check_secret(key: str | None):

    if key != STREAM_SECRET:
        raise HTTPException(
            status_code=403,
            detail="Forbidden"
        )

# HEALTH

@app.get("/health")
async def health():

    return {
        "status": "ok",
        "service": "ESP32 Camera Relay"
    }


# ESP32 -> RENDER
# POST /upload

@app.post("/upload")
async def upload_frame(
    request: Request,
    key: str | None = None
):

    global latest_frame
    global latest_frame_time

    check_secret(key)

    data = await request.body()

    if not data:
        raise HTTPException(
            status_code=400,
            detail="Empty frame"
        )

    if len(data) > MAX_FRAME_SIZE:
        raise HTTPException(
            status_code=413,
            detail="Frame too large"
        )

    # Проверяем JPEG
    if len(data) < 4 or data[0:2] != b"\xff\xd8":
        raise HTTPException(
            status_code=400,
            detail="Not a JPEG image"
        )

    if data[-2:] != b"\xff\xd9":
        raise HTTPException(
            status_code=400,
            detail="Incomplete JPEG image"
        )

    now = time.time()

    with frame_lock:
        latest_frame = data
        latest_frame_time = now

    return {
        "status": "ok",
        "size": len(data),
        "timestamp": now
    }

# STATUS

@app.get("/status")
async def status(
    key: str | None = None
):

    check_secret(key)

    with frame_lock:

        has_frame = latest_frame is not None
        frame_size = len(latest_frame) if latest_frame else 0

        if latest_frame_time:
            age = time.time() - latest_frame_time
        else:
            age = None

    return {
        "server": "online",
        "has_frame": has_frame,
        "frame_size_bytes": frame_size,
        "last_frame_seconds_ago": age
    }

# SNAPSHOT
# GET /snapshot
#
# Возвращает последний JPEG.
# Это самый простой и надёжный способ проверки.

@app.get("/snapshot")
async def snapshot(
    key: str | None = None
):

    check_secret(key)

    with frame_lock:

        if latest_frame is None:
            raise HTTPException(
                status_code=404,
                detail="No frame available"
            )

        frame = latest_frame

    return Response(
        content=frame,
        media_type="image/jpeg",
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Expires": "0"
        }
    )

# MJPEG GENERATOR

async def generate_stream():

    last_sent_timestamp = 0.0

    while True:

        with frame_lock:

            frame = latest_frame
            frame_timestamp = latest_frame_time

        # Пока нового кадра нет — ждём
        if (
            frame is None
            or frame_timestamp == last_sent_timestamp
        ):

            await asyncio.sleep(0.03)
            continue

        last_sent_timestamp = frame_timestamp

        # Формируем один MJPEG frame
        header = (
            b"--frame\r\n"
            b"Content-Type: image/jpeg\r\n"
            b"Content-Length: "
            + str(len(frame)).encode()
            + b"\r\n"
            b"\r\n"
        )

        yield header
        yield frame
        yield b"\r\n"

        # Небольшая пауза.
        # Реальная частота всё равно ограничена
        # скоростью отправки ESP32.
        await asyncio.sleep(0.01)

# STREAM
# GET /stream

@app.get("/stream")
async def stream(
    key: str | None = None
):

    check_secret(key)

    return StreamingResponse(
        generate_stream(),
        media_type="multipart/x-mixed-replace; boundary=frame",
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )

# WEB PAGE

@app.get("/", response_class=HTMLResponse)
async def index(
    key: str | None = None
):

    check_secret(key)

    return f"""
<!DOCTYPE html>

<html>

<head>

<meta charset="UTF-8">

<meta name="viewport"
      content="width=device-width, initial-scale=1">

<title>ESP32 Video Baby Monitor</title>

<style>

html, body {{
    margin: 0;
    padding: 0;
    background: #111;
    color: white;
    font-family: Arial, sans-serif;
}}

body {{
    text-align: center;
    padding: 15px;
}}

h1 {{
    font-size: 22px;
    margin-bottom: 15px;
}}

.camera {{
    display: block;
    width: 100%;
    max-width: 640px;
    height: auto;
    margin: auto;
    border-radius: 8px;
}}

.info {{
    margin-top: 15px;
    color: #aaa;
    font-size: 14px;
}}

.online {{
    color: #00ff66;
}}

</style>

</head>

<body>

<h1>ESP32 Video Baby Monitor</h1>

<img
    class="camera"
    src="/stream?key={key}"
>

<div class="info">

    <div class="online">
        ● Camera relay online
    </div>

    <div>
        OV5640 / 320x240 / MJPEG
    </div>

</div>

</body>

</html>
"""

# STARTUP

@app.on_event("startup")
async def startup_event():

    print("=" * 50)
    print("ESP32 CAMERA RELAY")
    print("=" * 50)
    print("Server started")
    print("Upload endpoint : /upload")
    print("Snapshot        : /snapshot")
    print("Stream          : /stream")
    print("Status          : /status")
    print("Health          : /health")
    print("=" * 50)
