import os
import time
import threading

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import (
    HTMLResponse,
    StreamingResponse,
    JSONResponse,
    Response
)

app = FastAPI(title="ESP32 Camera Relay")

# НАСТРОЙКИ

STREAM_SECRET = os.getenv("STREAM_SECRET", "change_me")

# ПОСЛЕДНИЙ КАДР

latest_frame = None
latest_frame_time = 0

frame_lock = threading.Lock()

# ПРОВЕРКА СЕКРЕТА

def check_secret(key: str | None):

    if key != STREAM_SECRET:
        raise HTTPException(
            status_code=403,
            detail="Forbidden"
        )

# ESP32 → СЕРВЕР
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

    # Ограничение примерно 2 MB
    if len(data) > 2 * 1024 * 1024:
        raise HTTPException(
            status_code=413,
            detail="Frame too large"
        )

    with frame_lock:

        latest_frame = data
        latest_frame_time = time.time()

    return {
        "status": "ok",
        "size": len(data)
    }

# СТАТУС
# GET /status

@app.get("/status")
async def status(
    key: str | None = None
):

    check_secret(key)

    with frame_lock:

        has_frame = latest_frame is not None

        if latest_frame_time:
            age = time.time() - latest_frame_time
        else:
            age = None

    return {
        "server": "online",
        "has_frame": has_frame,
        "last_frame_seconds_ago": age
    }

# ПОТОК MJPEG
# GET /stream

async def generate_stream():

    last_frame_time_sent = 0

    while True:

        with frame_lock:

            frame = latest_frame
            frame_time = latest_frame_time

        if (
            frame is not None
            and frame_time != last_frame_time_sent
        ):

            last_frame_time_sent = frame_time

            yield (
                b"--frame\r\n"
                b"Content-Type: image/jpeg\r\n"
                b"Content-Length: "
                + str(len(frame)).encode()
                + b"\r\n\r\n"
                + frame
                + b"\r\n"
            )

        else:

            # Не создаём бессмысленную нагрузку
            # когда нового кадра ещё нет.
            import asyncio

            await asyncio.sleep(0.05)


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

# ГЛАВНАЯ СТРАНИЦА
# GET /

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

<meta
    name="viewport"
    content="width=device-width, initial-scale=1"
>

<title>ESP32 Camera</title>

<style>

body {{
    background: #111;
    color: white;
    font-family: Arial;
    text-align: center;
    margin: 0;
    padding: 20px;
}}

h1 {{
    font-size: 22px;
}}

.camera {{
    width: 100%;
    max-width: 640px;
    height: auto;
}}

.status {{
    margin-top: 15px;
    color: #0f0;
}}

</style>

</head>

<body>

<h1>ESP32-S3 Camera</h1>

<img
    class="camera"
    src="/stream?key={key}"
>

<div class="status">
    Camera relay online
</div>

</body>

</html>
"""

# HEALTH CHECK

@app.get("/health")
async def health():

    return {
        "status": "ok"
    }
