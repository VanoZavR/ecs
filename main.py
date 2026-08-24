import asyncio
import os
import time
from typing import Optional

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response, StreamingResponse


app = FastAPI(title="ESP32 Camera Relay")

# Set the real value only in Render Environment Variables.
STREAM_SECRET = os.getenv("STREAM_SECRET", "change_me")
MAX_FRAME_SIZE = 2 * 1024 * 1024

latest_frame: Optional[bytes] = None
latest_frame_time = 0.0
latest_frame_sequence = 0
frame_condition = asyncio.Condition()

uploads_ok = 0
uploads_rejected = 0
http_uploads = 0
websocket_uploads = 0
active_websockets = 0
last_upload_process_ms = 0.0
max_upload_process_ms = 0.0


def check_secret(key: Optional[str]) -> None:
    if key != STREAM_SECRET:
        raise HTTPException(status_code=403, detail="Forbidden")


def is_valid_jpeg(data: bytes) -> bool:
    return len(data) >= 4 and data[:2] == b"\xff\xd8" and data[-2:] == b"\xff\xd9"


def no_cache_headers() -> dict[str, str]:
    return {
        "Cache-Control": "no-cache, no-store, must-revalidate",
        "Pragma": "no-cache",
        "Expires": "0",
    }


async def publish_frame(data: bytes) -> float:
    """Replace the last frame and wake viewers. Returns server work time."""
    global latest_frame, latest_frame_time, latest_frame_sequence
    global uploads_ok, last_upload_process_ms, max_upload_process_ms

    started = time.perf_counter()
    async with frame_condition:
        latest_frame = data
        latest_frame_time = time.time()
        latest_frame_sequence += 1
        frame_condition.notify_all()

    last_upload_process_ms = (time.perf_counter() - started) * 1000
    max_upload_process_ms = max(max_upload_process_ms, last_upload_process_ms)
    uploads_ok += 1
    return last_upload_process_ms


@app.get("/health")
async def health():
    return {"status": "ok", "service": "ESP32 Camera Relay"}


# HTTP upload remains available as a known-good fallback.
@app.post("/upload", response_class=Response)
async def upload_frame(request: Request, key: Optional[str] = None):
    global uploads_rejected, http_uploads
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
    if not is_valid_jpeg(data):
        uploads_rejected += 1
        raise HTTPException(status_code=400, detail="Invalid JPEG")

    process_ms = await publish_frame(data)
    http_uploads += 1
    return Response(status_code=200, content=b"",
                    headers={"X-Upload-Process-Ms": f"{process_ms:.2f}"})


@app.websocket("/ws")
async def websocket_upload(websocket: WebSocket):
    """ESP32 sends each JPEG as one binary WebSocket message.

    No per-frame application response is sent. TCP/TLS backpressure still
    protects the server; the ESP32 only sends one complete frame at a time.
    """
    global uploads_rejected, websocket_uploads, active_websockets

    if websocket.query_params.get("key") != STREAM_SECRET:
        await websocket.close(code=1008, reason="Forbidden")
        return

    await websocket.accept()
    active_websockets += 1
    try:
        while True:
            data = await websocket.receive_bytes()
            if len(data) > MAX_FRAME_SIZE or not is_valid_jpeg(data):
                uploads_rejected += 1
                # Bad frame is ignored. The existing connection stays usable.
                continue
            await publish_frame(data)
            websocket_uploads += 1
    except WebSocketDisconnect:
        pass
    finally:
        active_websockets = max(0, active_websockets - 1)


@app.get("/status")
async def status(key: Optional[str] = None):
    check_secret(key)
    frame = latest_frame
    age = time.time() - latest_frame_time if latest_frame_time else None
    return {
        "server": "online",
        "has_frame": frame is not None,
        "frame_size_bytes": len(frame) if frame else 0,
        "last_frame_seconds_ago": age,
        "uploads_ok": uploads_ok,
        "http_uploads": http_uploads,
        "websocket_uploads": websocket_uploads,
        "uploads_rejected": uploads_rejected,
        "active_websockets": active_websockets,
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
    last_sent_sequence = 0
    while True:
        async with frame_condition:
            await frame_condition.wait_for(
                lambda: latest_frame is not None
                and latest_frame_sequence != last_sent_sequence
            )
            frame = latest_frame
            sequence = latest_frame_sequence

        last_sent_sequence = sequence
        yield (
            b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: "
            + str(len(frame)).encode("ascii")
            + b"\r\n\r\n"
        )
        yield frame
        yield b"\r\n"


@app.get("/stream")
async def stream(key: Optional[str] = None):
    check_secret(key)
    return StreamingResponse(
        generate_stream(),
        media_type="multipart/x-mixed-replace; boundary=frame",
        headers={**no_cache_headers(), "X-Accel-Buffering": "no"},
    )


@app.get("/", response_class=HTMLResponse)
async def index(key: Optional[str] = None):
    check_secret(key)
    return f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>ESP32 Video Baby Monitor</title>
<style>html,body{{margin:0;background:#111;color:#fff;font-family:Arial,sans-serif}}body{{text-align:center;padding:15px}}h1{{font-size:22px}}.camera{{display:block;width:100%;max-width:640px;height:auto;margin:auto;border-radius:8px}}.info{{margin-top:15px;color:#aaa;font-size:14px}}.online{{color:#00ff66}}</style>
</head><body><h1>ESP32 Video Baby Monitor</h1>
<img class="camera" src="/stream?key={key}" alt="Camera stream">
<div class="info"><div class="online">● Camera relay online</div><div>OV5640 / 320×240 / MJPEG over WebSocket relay</div></div>
</body></html>"""


@app.on_event("startup")
async def startup_event():
    print("=" * 52)
    print("ESP32 CAMERA RELAY: HTTP fallback + WebSocket upload")
    print("HTTP upload : /upload")
    print("WS upload   : /ws")
    print("Viewer      : /stream")
    print("Diagnostics : /status")
    print("=" * 52)
