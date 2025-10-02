# WebSocket Notification Server

A FastAPI-based WebSocket server that supports real-time notifications with shutdown capabilities.

## Features

- WebSocket endpoint for real-time communication
- Connection management and tracking
- Shutdown with 30-minute timeout
- Periodic notifications (every 10 seconds)
- Manual notification broadcasting
- Connection status monitoring

## Installation

1. Install dependencies:
```bash
pip install -r requirements.txt
```

## Usage

### Starting the Server

```bash
uvicorn main:app
```

The server will start on `http://localhost:8000`.

### API Endpoints

- `GET /active` — Get active connection count and client IDs
- `POST /broadcast` — Send a message to all connected clients
- `WS /ws` — WebSocket endpoint for real-time communication

### WebSocket Connection

Connect to `ws://localhost:8000/ws` to establish a WebSocket connection.

### Test Client

Open `test_websocket.html` in a browser to connect to the server and view incoming messages.
- It auto-connects to `ws://localhost:8000/ws` on page load.
- Use the Connect/Disconnect buttons to manage the WebSocket.

### Broadcasting a Message

Send a broadcast to all connected clients:
```bash
curl -X POST "http://localhost:8000/broadcast" \
     -H "Content-Type: application/json" \
     -d "{\"message\": \"Hello, world!\"}"
```

### Checking Active Connections

```bash
curl http://localhost:8000/active
```

## Shutdown

The server performs a shutdown when it receives a termination signal. During shutdown:

- New WebSocket connections are rejected with a notice
- Connected clients receive periodic `shutdown_notification` updates with remaining time
- After 30 minutes, any remaining clients receive a `server_force_shutdown` notice and connections are closed

Triggering shutdown:
- Press `Ctrl+C` in the server terminal (SIGINT)
- Send SIGTERM to the process.

If any connection is still active, they will be notified of a shutdown and the timer will start. Clients can either disconnect themselves so the server can be shut down or after 30 minutes, they will be forcefully disconnected.
