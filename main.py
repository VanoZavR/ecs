import asyncio
import json
import os
import time
from collections import deque
from typing import Optional

from fastapi import (
    FastAPI,
    HTTPException,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.responses import HTMLResponse, Response, StreamingResponse

app = FastAPI(title="ESP32 Video + Audio Baby Monitor")

STREAM_SECRET = os.getenv("STREAM_SECRET", "change_me")
MAX_FRAME_SIZE = 2 * 1024 * 1024
MAX_AUDIO_CHUNK_SIZE = 8192
AUDIO_SAMPLE_RATE = 8000
TALK_QUEUE_MAX = 10  # at most two seconds of talkback audio

latest_frame: Optional[bytes] = None
latest_frame_sequence = 0
latest_frame_time = 0.0
frame_condition = asyncio.Condition()

latest_audio: Optional[bytes] = None
latest_audio_sequence = 0
audio_condition = asyncio.Condition()

# Phone -> ESP32 talkback. This is a bounded FIFO so speech stays in order,
# but an old network backlog is dropped instead of being heard late.
talk_queue: deque[tuple[int, bytes]] = deque()
talk_sequence = 0
talk_condition = asyncio.Condition()

video_uploads = 0
audio_uploads = 0
audio_rejected = 0
talk_uploads = 0
talk_dropped = 0


def check_secret(key: Optional[str]) -> None:
    if key != STREAM_SECRET:
        raise HTTPException(status_code=403, detail="Forbidden")


def is_valid_jpeg(data: bytes) -> bool:
    return len(data) >= 4 and data[:2] == b"\xff\xd8" and data[-2:] == b"\xff\xd9"


def no_cache() -> dict[str, str]:
    return {"Cache-Control": "no-cache, no-store, must-revalidate", "Pragma": "no-cache", "Expires": "0"}


def collect_talk(after: int, max_bytes: int = 6400) -> tuple[bytes, int]:
    output = bytearray()
    last_sequence = after
    for sequence, chunk in talk_queue:
        if sequence <= after:
            continue
        if output and len(output) + len(chunk) > max_bytes:
            break
        output.extend(chunk)
        last_sequence = sequence
    return bytes(output), last_sequence


@app.get("/health")
async def health():
    return {"status": "ok", "service": "ESP32 Video + Audio Baby Monitor"}


@app.post("/upload", response_class=Response)
async def upload_video(request: Request, key: Optional[str] = None):
    """Current HTTP camera endpoint. It stays unchanged for the proven video path."""
    global latest_frame, latest_frame_sequence, latest_frame_time, video_uploads
    check_secret(key)
    data = await request.body()
    if not data:
        raise HTTPException(status_code=400, detail="Empty frame")
    if len(data) > MAX_FRAME_SIZE:
        raise HTTPException(status_code=413, detail="Frame too large")
    if not is_valid_jpeg(data):
        raise HTTPException(status_code=400, detail="Invalid JPEG")
    async with frame_condition:
        latest_frame = data
        latest_frame_time = time.time()
        latest_frame_sequence += 1
        frame_condition.notify_all()
    video_uploads += 1
    return Response(status_code=200, content=b"")


@app.post("/audio", response_class=Response)
async def upload_audio(request: Request, key: Optional[str] = None, talk_after: int = 0):
    """Receives ESP32 microphone PCM and returns queued phone talkback PCM."""
    global latest_audio, latest_audio_sequence, audio_uploads, audio_rejected
    check_secret(key)
    data = await request.body()
    if not data or len(data) > MAX_AUDIO_CHUNK_SIZE or len(data) % 2:
        audio_rejected += 1
        raise HTTPException(status_code=400, detail="Invalid PCM chunk")
    async with audio_condition:
        # Keep only the newest chunk. If a phone/network lags, old audio is
        # discarded rather than played late.
        latest_audio = data
        latest_audio_sequence += 1
        audio_condition.notify_all()
    audio_uploads += 1

    async with talk_condition:
        # A rebooted ESP can report a sequence that is newer than the server.
        # Reset it to the server's current position, then deliver new speech.
        if talk_after < 0 or talk_after > talk_sequence:
            talk_after = talk_sequence
        talk_data, talk_last = collect_talk(talk_after)

    return Response(
        status_code=200,
        content=talk_data,
        media_type="application/octet-stream",
        headers={
            **no_cache(),
            "X-Talk-Sequence": str(talk_last),
            "X-Talk-Latest": str(talk_sequence),
        },
    )


@app.get("/audio")
async def get_audio(after: int = 0, key: Optional[str] = None):
    """Long-poll the newest PCM chunk for the browser's Web Audio player."""
    check_secret(key)
    async with audio_condition:
        try:
            await asyncio.wait_for(
                audio_condition.wait_for(lambda: latest_audio is not None and latest_audio_sequence != after),
                timeout=12,
            )
        except asyncio.TimeoutError:
            return Response(status_code=204, headers=no_cache())
        data = latest_audio
        sequence = latest_audio_sequence
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={
            **no_cache(),
            "X-Audio-Sequence": str(sequence),
            "X-Audio-Sample-Rate": str(AUDIO_SAMPLE_RATE),
            "X-Audio-Format": "s16le-mono",
        },
    )


@app.post("/talk", response_class=Response)
async def upload_talk(request: Request, key: Optional[str] = None):
    """Phone microphone -> bounded PCM queue for the ESP32 speaker."""
    global talk_sequence, talk_uploads, talk_dropped
    check_secret(key)
    data = await request.body()
    if not data or len(data) > MAX_AUDIO_CHUNK_SIZE or len(data) % 2:
        raise HTTPException(status_code=400, detail="Invalid talkback PCM chunk")
    async with talk_condition:
        talk_sequence += 1
        if len(talk_queue) >= TALK_QUEUE_MAX:
            talk_queue.popleft()
            talk_dropped += 1
        talk_queue.append((talk_sequence, data))
        talk_condition.notify_all()
    talk_uploads += 1
    return Response(status_code=200, content=b"")


@app.get("/talk")
async def get_talk(after: int = 0, key: Optional[str] = None):
    """ESP32 polls the next queued PCM fragment in chronological order."""
    check_secret(key)
    async with talk_condition:
        try:
            await asyncio.wait_for(
                talk_condition.wait_for(lambda: any(sequence > after for sequence, _ in talk_queue)),
                timeout=12,
            )
        except asyncio.TimeoutError:
            return Response(status_code=204, headers=no_cache())
        sequence, data = next(item for item in talk_queue if item[0] > after)
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={**no_cache(), "X-Talk-Sequence": str(sequence), "X-Audio-Format": "s16le-mono"},
    )


@app.get("/status")
async def status(key: Optional[str] = None):
    check_secret(key)
    return {
        "server": "online",
        "has_frame": latest_frame is not None,
        "frame_size_bytes": len(latest_frame) if latest_frame else 0,
        "last_frame_seconds_ago": time.time() - latest_frame_time if latest_frame_time else None,
        "video_uploads": video_uploads,
        "audio_uploads": audio_uploads,
        "audio_rejected": audio_rejected,
        "audio_sample_rate_hz": AUDIO_SAMPLE_RATE,
        "talk_uploads": talk_uploads,
        "talk_queue": len(talk_queue),
        "talk_dropped": talk_dropped,
    }


@app.get("/snapshot")
async def snapshot(key: Optional[str] = None):
    check_secret(key)
    if latest_frame is None:
        raise HTTPException(status_code=404, detail="No frame available")
    return Response(content=latest_frame, media_type="image/jpeg", headers=no_cache())


async def generate_stream():
    last_sequence = 0
    while True:
        async with frame_condition:
            await frame_condition.wait_for(lambda: latest_frame is not None and latest_frame_sequence != last_sequence)
            frame = latest_frame
            last_sequence = latest_frame_sequence
        yield b"--frame\r\nContent-Type: image/jpeg\r\nContent-Length: " + str(len(frame)).encode() + b"\r\n\r\n"
        yield frame
        yield b"\r\n"


@app.get("/stream")
async def stream(key: Optional[str] = None):
    check_secret(key)
    return StreamingResponse(
        generate_stream(),
        media_type="multipart/x-mixed-replace; boundary=frame",
        headers={**no_cache(), "X-Accel-Buffering": "no"},
    )


@app.get("/", response_class=HTMLResponse)
async def index(key: Optional[str] = None):
    check_secret(key)
    key_json = json.dumps(key)
    return f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ESP32 Video Baby Monitor</title>
<style>html,body{{margin:0;background:#111;color:#fff;font-family:Arial,sans-serif}}body{{text-align:center;padding:15px}}h1{{font-size:22px}}.camera{{display:block;width:100%;max-width:640px;margin:auto;border-radius:8px}}button{{margin:12px 5px;padding:12px 18px;font-size:16px;border:0;border-radius:8px;background:#00a85a;color:#fff}}input{{width:180px}}#audioState{{color:#aaa;font-size:14px}}</style>
</head><body><h1>ESP32 Video Baby Monitor</h1>
<img class="camera" src="/stream?key={key}" alt="Camera stream">
<button id="audioButton">Включить звук</button><button id="talkButton">Говорить няне</button><br>
<label>Громкость: <input id="volume" type="range" min="0" max="100" value="80"></label><div id="audioState">Звук выключен</div>
<script>
const key = {key_json}; let context, playGain, nextPlay = 0, sequence = 0, running = false;
function playPcm(buffer) {{
  const input = new Int16Array(buffer); const audio = context.createBuffer(1, input.length, 8000);
  const channel = audio.getChannelData(0); for (let i = 0; i < input.length; i++) channel[i] = input[i] / 32768;
  const source = context.createBufferSource(); source.buffer = audio; source.connect(playGain);
  const now = context.currentTime; if (nextPlay < now + 0.45) nextPlay = now + 0.45;
  source.start(nextPlay); nextPlay += audio.duration;
}}
async function receiveAudio() {{
  while (running) {{
    try {{
      const response = await fetch(`/audio?key=${{encodeURIComponent(key)}}&after=${{sequence}}`, {{cache:"no-store"}});
      if (response.status === 204) continue;
      if (!response.ok) throw new Error(`HTTP ${{response.status}}`);
      sequence = Number(response.headers.get("X-Audio-Sequence")); playPcm(await response.arrayBuffer());
      document.getElementById("audioState").textContent = "Звук подключён";
    }} catch (error) {{ document.getElementById("audioState").textContent = "Ошибка звука: " + error; await new Promise(r => setTimeout(r, 1000)); }}
  }}
}}
document.getElementById("audioButton").onclick = async () => {{
  const button = document.getElementById("audioButton");
  if (running) {{ running = false; await context.close(); button.textContent = "Включить звук"; document.getElementById("audioState").textContent = "Звук выключен"; return; }}
  context = new (window.AudioContext || window.webkitAudioContext)({{sampleRate:8000}}); playGain = context.createGain(); playGain.connect(context.destination); playGain.gain.value = document.getElementById("volume").value / 100;
  await context.resume(); nextPlay = 0; running = true; button.textContent = "Выключить звук"; receiveAudio();
}};
document.getElementById("volume").oninput = event => {{ if (playGain) playGain.gain.value = event.target.value / 100; }};
let talking = false, talkContext, talkSource, talkProcessor, talkMute, talkStream, talkSamples = [], talkBusy = false;
function downsampleTo8k(input, sourceRate) {{
  const ratio = sourceRate / 8000, out = new Int16Array(Math.floor(input.length / ratio));
  for (let i = 0; i < out.length; i++) {{
    const start = Math.floor(i * ratio), end = Math.min(input.length, Math.floor((i + 1) * ratio));
    let sum = 0; for (let j = start; j < end; j++) sum += input[j];
    out[i] = Math.max(-32768, Math.min(32767, Math.round((sum / Math.max(1, end - start)) * 32767)));
  }} return out;
}}
async function sendTalk(samples) {{
  if (talkBusy) return; talkBusy = true;
  try {{ await fetch(`/talk?key=${{encodeURIComponent(key)}}`, {{method:"POST", headers:{{"Content-Type":"application/octet-stream"}}, body:samples.buffer}}); }}
  finally {{ talkBusy = false; }}
}}
document.getElementById("talkButton").onclick = async () => {{
  const button = document.getElementById("talkButton");
  if (talking) {{ talking = false; talkProcessor.disconnect(); talkSource.disconnect(); talkMute.disconnect(); talkStream.getTracks().forEach(t => t.stop()); await talkContext.close(); button.textContent = "Говорить няне"; return; }}
  talkStream = await navigator.mediaDevices.getUserMedia({{audio:{{echoCancellation:true,noiseSuppression:true,autoGainControl:true}}}});
  talkContext = new (window.AudioContext || window.webkitAudioContext)(); await talkContext.resume();
  talkSource = talkContext.createMediaStreamSource(talkStream); talkProcessor = talkContext.createScriptProcessor(4096, 1, 1);
  talkProcessor.onaudioprocess = event => {{
    const pcm = downsampleTo8k(event.inputBuffer.getChannelData(0), talkContext.sampleRate);
    for (const sample of pcm) talkSamples.push(sample);
    while (talkSamples.length >= 1600) sendTalk(new Int16Array(talkSamples.splice(0, 1600)));
  }};
  talkMute = talkContext.createGain(); talkMute.gain.value = 0; talkSource.connect(talkProcessor); talkProcessor.connect(talkMute); talkMute.connect(talkContext.destination); talking = true; button.textContent = "Остановить разговор";
}};
</script></body></html>"""


@app.on_event("startup")
async def startup():
    print("ESP32 BABY MONITOR: video, audio and phone talkback relay")

@app.websocket("/ws/test")
async def websocket_test(websocket: WebSocket):

    key = websocket.query_params.get("key")

    if not STREAM_SECRET or key != STREAM_SECRET:
        await websocket.close(code=1008)
        return

    await websocket.accept()

    print("WEBSOCKET: TEST CLIENT CONNECTED")

    try:

        await websocket.send_json({
            "status": "connected",
            "service": "Baby Monitor WebSocket"
        })

        while True:

            message = await websocket.receive_text()

            await websocket.send_json({
                "status": "ok",
                "received": message
            })

    except WebSocketDisconnect:

        print("WEBSOCKET: TEST CLIENT DISCONNECTED")


@app.websocket("/ws/binary-test")
async def websocket_binary_test(websocket: WebSocket):

    key = websocket.query_params.get("key")

    if not STREAM_SECRET or key != STREAM_SECRET:

        await websocket.close(code=1008)

        return

    await websocket.accept()

    print("WS BINARY: CLIENT CONNECTED")

    packets = 0
    total_bytes = 0

    try:

        await websocket.send_json({
            "status": "connected",
            "mode": "binary-test",
            "packet_size": 3200
        })

        while True:

            message = await websocket.receive()

            if message["type"] == "websocket.disconnect":
                break

            data = message.get("bytes")

            if data is None:

                await websocket.close(code=1003)

                break

            if len(data) != 3200:

                await websocket.close(code=1008)

                break

            packets += 1

            total_bytes += len(data)

            await websocket.send_bytes(data)

            if packets % 25 == 0:

                print(
                    f"WS BINARY: "
                    f"packets={packets} "
                    f"bytes={total_bytes}"
                )

    except WebSocketDisconnect:

        pass

    finally:

        print(
            f"WS BINARY: DISCONNECTED "
            f"packets={packets} "
            f"bytes={total_bytes}"
        )


# ==================================================
# ESP32 WEBSOCKET AUDIO CHANNEL
# ==================================================

ws_device_connected = False
ws_audio_packets = 0
ws_audio_bytes = 0
ws_audio_rejected = 0


@app.websocket("/ws/device")
async def websocket_device(websocket: WebSocket):

    global ws_device_connected
    global ws_audio_packets
    global ws_audio_bytes
    global ws_audio_rejected

    global latest_audio
    global latest_audio_sequence
    global audio_uploads

    key = websocket.query_params.get("key")

    if not STREAM_SECRET or key != STREAM_SECRET:
        await websocket.close(code=1008)
        return

    if ws_device_connected:
        await websocket.close(code=1008)
        return

    ws_device_connected = True

    try:

        await websocket.accept()

        print("WS DEVICE: CONNECTED")

        await websocket.send_json({
            "status": "connected",
            "mode": "device",
            "sample_rate": 8000,
            "format": "s16le-mono",
            "packet_size": 3200
        })

        while True:

            message = await websocket.receive()

            if message["type"] == "websocket.disconnect":
                break

            data = message.get("bytes")

            if data is None:
                continue

            if len(data) != 3200:

                ws_audio_rejected += 1
                continue

            async with audio_condition:

                latest_audio = data

                latest_audio_sequence += 1

                audio_condition.notify_all()

            audio_uploads += 1

            ws_audio_packets += 1

            ws_audio_bytes += len(data)

            if ws_audio_packets % 25 == 0:

                print(
                    f"WS AUDIO: "
                    f"packets={ws_audio_packets} "
                    f"bytes={ws_audio_bytes} "
                    f"rejected={ws_audio_rejected}"
                )

    except WebSocketDisconnect:

        pass

    finally:

        ws_device_connected = False

        async with audio_condition:
            latest_audio = None

        print("WS DEVICE: DISCONNECTED")


@app.get("/ws/status")
async def websocket_status(key: Optional[str] = None):

    check_secret(key)

    return {
        "device_connected": ws_device_connected,
        "audio_packets": ws_audio_packets,
        "audio_bytes": ws_audio_bytes,
        "audio_rejected": ws_audio_rejected,
        "sample_rate": 8000,
        "packet_size": 3200
    }
