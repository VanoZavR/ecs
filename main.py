import asyncio
import os
import time
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, Response, StreamingResponse


app = FastAPI(title="ESP32 Camera Relay")

# In Render, set this as an Environment Variable. Do not put the real key here.
STREAM_SECRET = os.getenv("STREAM_SECRET", "change_me")
MAX_FRAME_SIZE = 2 * 1024 * 1024

# The JPEG object is immutable. Replacing the reference is fast; we do not
# decode, save, resize, or copy a frame on the server upload path.
latest_frame: Optional[bytes] = None
latest_frame_time = 0.0
latest_frame_sequence = 0
frame_condition = asyncio.Condition()

# Lightweight diagnostics. These are server processing times only, not the
# internet round-trip time between ESP32 and Render.
uploads_ok = 0
uploads_rejected = 0
last_upload_process_ms = 0.0
max_upload_process_ms = 0.0
last_frame_size = 0


def check_secret(key: Optional[str]) -> None:
    if key != STREAM_SECRET:
        raise HTTPException(status_code=403, detail="Forbidden")


def no_cache_headers() -> dict[str, str]:
    return {
        "Cache-Control": "no-cache, no-store, must-revalidate",
        "Pragma": "no-cache",
        "Expires": "0",
    }


@app.get("/health")
async def health():
    return {"status": "ok", "service": "ESP32 Camera Relay"}


@app.post("/upload", response_class=Response)
async def upload_frame(request: Request, key: Optional[str] = None):
    """Receive one complete JPEG and replace the previous frame.

    The empty 200 response is intentional: it avoids JSON serialization and
    response payload bytes, while retaining the ESP32 confirmation mechanism.
    """
    global latest_frame, latest_frame_time, latest_frame_sequence
    global uploads_ok, uploads_rejected, last_upload_process_ms
    global max_upload_process_ms, last_frame_size

    process_started = time.perf_counter()
    check_secret(key)

    declared_size = request.headers.get("content-length")
    if declared_size:
        try:
            if int(declared_size) > MAX_FRAME_SIZE:
                uploads_rejected += 1
                raise HTTPException(status_code=413, detail="Frame too large")
        except ValueError:
            uploads_rejected += 1
            raise HTTPException(status_code=400, detail="Invalid Content-Length")

    data = await request.body()
    if not data:
        uploads_rejected += 1
        raise HTTPException(status_code=400, detail="Empty frame")
    if len(data) > MAX_FRAME_SIZE:
        uploads_rejected += 1
        raise HTTPException(status_code=413, detail="Frame too large")
    if len(data) < 4 or data[:2] != b"\xff\xd8" or data[-2:] != b"\xff\xd9":
        uploads_rejected += 1
        raise HTTPException(status_code=400, detail="Invalid JPEG")

    now = time.time()
    async with frame_condition:
        latest_frame = data
        latest_frame_time = now
        latest_frame_sequence += 1
        frame_condition.notify_all()

    last_frame_size = len(data)
    last_upload_process_ms = (time.perf_counter() - process_started) * 1000
    max_upload_process_ms = max(max_upload_process_ms, last_upload_process_ms)
    uploads_ok += 1

    # Keep HTTP 200 because the ESP32 checks it. Empty body means Content-Length: 0.
    return Response(
        status_code=200,
        content=b"",
        headers={"X-Upload-Process-Ms": f"{last_upload_process_ms:.2f}"},
    )


@app.get("/status")
async def status(key: Optional[str] = None):
    check_secret(key)
    frame = latest_frame
    frame_time = latest_frame_time
    age = time.time() - frame_time if frame_time else None
    return {
        "server": "online",
        "has_frame": frame is not None,
        "frame_size_bytes": len(frame) if frame else 0,
        "last_frame_seconds_ago": age,
        "uploads_ok": uploads_ok,
        "uploads_rejected": uploads_rejected,
        "last_upload_process_ms": round(last_upload_process_ms, 2),
        "max_upload_process_ms": round(max_upload_process_ms, 2),
    }


@app.get("/snapshot")
async def snapshot(key: Optional[str] = None):
    check_secret(key)
    frame = latest_frame
    if frame is None:
        raise HTTPException(status_code=404, detail="No frame available")
    return Response(content=frame, media_type="image/jpeg", headers=no_cache_headers())


async def generate_stream():
    """Send each new frame once, without a 30 ms polling loop."""
    last_sent_sequence = 0
    while True:
        async with frame_condition:
            await frame_condition.wait_for(
                lambda: latest_frame is not None
                and latest_frame_sequence != last_sent_sequence
            )
            frame = latest_frame
            sequence = latest_frame_sequence

        # Keep the lock-free network send outside the condition so a slow phone
        # never delays a new ESP32 upload.
        last_sent_sequence = sequence
        header = (
            b"--frame\r\n"
            b"Content-Type: image/jpeg\r\n"
            b"Content-Length: "
            + str(len(frame)).encode("ascii")
            + b"\r\n\r\n"
        )
        yield header
        yield frame
        yield b"\r\n"


@app.get("/stream")
async def stream(key: Optional[str] = None):
    check_secret(key)
    return StreamingResponse(
        generate_stream(),
        media_type="multipart/x-mixed-replace; boundary=frame",
        headers={
            **no_cache_headers(),
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/", response_class=HTMLResponse)
async def index(key: Optional[str] = None):
    check_secret(key)
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>ESP32 Video Baby Monitor</title>
  <style>
    html, body {{ margin:0; background:#111; color:#fff; font-family:Arial,sans-serif; }}
    body {{ text-align:center; padding:15px; }}
    h1 {{ font-size:22px; margin:0 0 15px; }}
    .camera {{ display:block; width:100%; max-width:640px; height:auto; margin:auto; border-radius:8px; }}
    .info {{ margin-top:15px; color:#aaa; font-size:14px; }}
    .online {{ color:#00ff66; }}
  </style>
</head>
<body>
  <h1>ESP32 Video Baby Monitor</h1>
  <img class="camera" src="/stream?key={key}" alt="Camera stream">
  <div class="info"><div class="online">● Camera relay online</div><div>OV5640 / 320×240 / MJPEG</div></div>
</body>
</html>"""


@app.on_event("startup")
async def startup_event():
    print("=" * 50)
    print("ESP32 CAMERA RELAY: optimized upload and event-driven MJPEG")
    print("Upload endpoint : /upload")
    print("Snapshot        : /snapshot")
    print("Stream          : /stream")
    print("Status          : /status")
    print("=" * 50)
