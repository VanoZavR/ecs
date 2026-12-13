# Baby Monitor — Backend

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)
![IoT](https://img.shields.io/badge/IoT-ESP32-blue)
![Status](https://img.shields.io/badge/Status-In_Development-orange)

## Overview

Backend service for a personal IoT baby monitoring
system providing remote video and audio transmission.

The project combines embedded hardware,
a cloud backend and a mobile application.

## System Architecture

```mermaid
flowchart LR
    A[ESP32-S3] -->|HTTPS / WebSocket| B[FastAPI Backend]
    B --> C[Mobile Application]
    C -->|Talkback| B
    B --> A
```

## Tech Stack

| Component | Technology |
|---|---|
| Microcontroller | ESP32-S3 |
| Camera | OV5640 |
| Microphone | INMP441 |
| Backend | Python, FastAPI |
| Communication | HTTP, HTTPS, WebSocket |
| Mobile | React Native, TypeScript, Expo |
| Cloud | Render |
| API Testing | Postman |

## Features

- JPEG video transmission
- MJPEG video streaming
- PCM audio transmission
- Experimental WebSocket communication
- Experimental two-way audio
- Device status monitoring
- Stream access authorization

## Local Setup

Clone the repository:

```bash
git clone https://github.com/VanoZavR/ecs.git
cd ecs
```

Create a virtual environment:

```powershell
python -m venv .venv
```

Install dependencies:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Set a local test secret:

```powershell
$env:STREAM_SECRET = "local-demo-key"
```

Start the development server:

```powershell
.\.venv\Scripts\python.exe -m uvicorn main:app --host 127.0.0.1 --port 8000
```

### Local endpoints

- Health check: http://127.0.0.1:8000/health
- Swagger UI: http://127.0.0.1:8000/docs
- OpenAPI: http://127.0.0.1:8000/openapi.json

Use fictional test data and a dedicated local secret.
Do not connect private monitoring devices to public
demonstration environments.

## API Overview

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | Server health check |
| GET | `/status` | Device and stream statistics |
| POST | `/upload` | Upload JPEG frame |
| GET | `/snapshot` | Retrieve latest JPEG frame |
| GET | `/stream` | MJPEG video stream |
| POST | `/audio` | Upload PCM audio |
| GET | `/audio` | Retrieve PCM audio |
| POST | `/talk` | Upload talkback audio |
| GET | `/talk` | Retrieve talkback audio |
| WebSocket | `/ws/video` | Video and audio upload |
| WebSocket | `/ws/listen` | Live audio subscription |

Protected endpoints require authorization.

The WebSocket implementation is experimental.

## QA Activities

- Functional testing
- REST API testing
- Positive and negative API checks
- Integration testing
- Mobile testing on iOS
- Log analysis
- Connection stability investigation
- Retesting after fixes

## Baseline Test Results

Results from an earlier stable video-only baseline:

| Metric | Result |
|---|---|
| Successful frame uploads | 259 / 260 |
| Success rate | 99.62% |
| Average HTTP operation time | 384 ms |
| Video frame rate | Approx. 2.6 FPS |

These results do not represent the current
experimental video and audio implementation.

## Known Issues

- Audio transmission stability
- Audio packet loss
- WebSocket connection stability
- Video recovery after mobile app interruption

## Security

Secrets are managed through environment variables.

Real credentials and private video or audio
recordings must not be committed to this repository.

## Project Status

Active development and testing.

## Author

Ivan Gauzer

[GitHub profile](https://github.com/VanoZavR)
