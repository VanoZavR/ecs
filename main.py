import os
import time
import asyncio
import threading

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import (
    HTMLResponse,
    StreamingResponse,
    JSONResponse,
    Response
)

app = FastAPI(title="ESP32 Camera Relay")

# ============================================================
# НАСТРОЙКИ
# ============================================================

STREAM_SECRET = os.getenv("STREAM_SECRET", "change_me")

MAX_FRAME_SIZE = 2 * 1024 * 1024

# ============================================================
# ХРАНИЛИЩЕ ПОСЛЕДНЕГО КАДРА
# ============================================================

latest_frame = None
latest_frame_time = 0.0

frame_lock = threading.Lock()


# ============================================================
# ПРОВЕРКА СЕКРЕТА
# ============================================================

def check_secret(key: str | None):

    if not key or key != STREAM_SECRET:
        raise HTTPException(
            status_code=403,
            detail="Forbidden"
        )


# ============================================================
# ESP32 → RENDER
# POST /upload
# ============================================================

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
    if not data.startswith(b"\xff\xd8"):
        raise HTTPException(
            status_code=400,
            detail="Not a JPEG image"
        )

    with frame_lock:

        latest_frame = data
        latest_frame_time = time.time()

    return {
        "status": "ok",
        "size": len(data),
        "timestamp": latest_frame_time
    }


# ============================================================
# STATUS
# GET /status
# ============================================================

@app.get("/status")
async def status(
    key: str | None = None
):

    check_secret(key)

    with frame_lock:

        has_frame = latest_frame is not None

        if latest_frame_time > 0:
            age = time.time() - latest_frame_time
        else:
            age = None

        frame_size = (
            len(latest_frame)
            if latest_frame is not None
            else 0
        )

    return {
        "server": "online",
        "has_frame": has_frame,
        "frame_size_bytes": frame_size,
        "last_frame_seconds_ago": age
    }


# ============================================================
# SNAPSHOT
# GET /snapshot
#
# Возвращает один JPEG.
# Это отдельный диагностический endpoint.
# ============================================================

@app.get("/snapshot")
async def snapshot(
    key: str | None = None
):

    check_secret(key)

    with frame_lock:

        if latest_frame is None:
            raise HTTPException(
                status_code=404,
                detail="No frame received yet"
            )

        frame = bytes(latest_frame)

    return Response(
        content=frame,
        media_type="image/jpeg",
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache"
        }
    )


# ============================================================
# MJPEG STREAM GENERATOR
# ============================================================

async def generate_stream():

    last_frame_time_sent = 0.0

    while True:

        with frame_lock:

            frame = latest_frame
            frame_time = latest_frame_time

            if frame is not None:
                frame = bytes(frame)

        # Если появился новый кадр
        if (
            frame is not None
            and frame_time != last_frame_time_sent
        ):

            last_frame_time_sent = frame_time

            header = (
                b"--frame\r\n"
                b"Content-Type: image/jpeg\r\n"
                b"Content-Length: "
                + str(len(frame)).encode()
                + b"\r\n"
                b"Cache-Control: no-cache\r\n"
                b"\r\n"
            )

            yield header
            yield frame
            yield b"\r\n"

        else:

            await asyncio.sleep(0.05)


# ============================================================
# MJPEG STREAM
# GET /stream
# ============================================================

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
            "Connection": "keep-alive"
        }
    )


# ============================================================
# ГЛАВНАЯ СТРАНИЦА
# GET /
# ============================================================

@app.get("/", response_class=HTMLResponse)
async def index(
    key: str | None = None
):

    check_secret(key)

    stream_url = f"/stream?key={key}"

    snapshot_url = f"/snapshot?key={key}"

    status_url = f"/status?key={key}"

    return f"""
<!DOCTYPE html>

<html>

<head>

<meta charset="UTF-8">

<meta
    name="viewport"
    content="width=device-width, initial-scale=1"
>

<title>ESP32 Camera</title>

<style>

body {{
    background: #111;
    color: white;
    font-family: Arial, sans-serif;
    text-align: center;
    margin: 0;
    padding: 15px;
}}

h1 {{
    font-size: 22px;
}}

.camera {{
    width: 100%;
    max-width: 640px;
    height: auto;
    display: block;
    margin: 15px auto;
    background: #000;
}}

.button {{
    display: inline-block;
    padding: 10px 15px;
    margin: 5px;
    background: #333;
    color: white;
    text-decoration: none;
    border-radius: 6px;
}}

.status {{
    margin-top: 15px;
    color: #00ff00;
    font-family: monospace;
}}

</style>

</head>

<body>

<h1>ESP32-S3 Camera</h1>

<img
    class="camera"
    src="{stream_url}"
>

<div class="status">
    Camera relay online
</div>

<div>

<a
    class="button"
    href="{snapshot_url}"
    target="_blank"
>
    Snapshot
</a>

<a
    class="button"
    href="{status_url}"
    target="_blank"
>
    Status
</a>

</div>

</body>

</html>
"""


# ============================================================
# HEALTH CHECK
# GET /health
#
# Этот endpoint НЕ требует secret.
# Render сможет использовать его для проверки сервера.
# ============================================================

@app.get("/health")
async def health():

    return {
        "status": "ok",
        "service": "ESP32 Camera Relay"
    }
