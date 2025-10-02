import asyncio
import json
import logging
import signal
import time
from typing import Dict
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from pydantic import BaseModel
import uvicorn
from datetime import datetime


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}
        self.connection_count = 0
        self.shutdown_initiated = False
        self.shutdown_start_time = None

    async def connect(self, websocket: WebSocket, client_id: str) -> bool:
        if self.shutdown_initiated:
            try:
                await websocket.accept()
                shutdown_message = json.dumps({
                    "type": "server_shutdown_initiated",
                    "message": "Server is shutting down. Please try again later.",
                    "shutdown_timestamp": datetime.fromtimestamp(self.shutdown_start_time).strftime(
                        "%Y-%m-%d %H:%M:%S"),
                    "timeout_minutes": 30
                })
                await websocket.send_text(shutdown_message)
                await websocket.close(code=1013)
            finally:
                logger.info(f"Rejected connection {client_id} due to shutdown in progress")
            return False

        await websocket.accept()
        self.active_connections[client_id] = websocket
        self.connection_count += 1
        logger.info(f"Client {client_id} connected. Total connections: {self.connection_count}")
        return True

    def disconnect(self, client_id: str):
        if client_id in self.active_connections:
            del self.active_connections[client_id]
            self.connection_count -= 1
            logger.info(f"Client {client_id} disconnected. Total connections: {self.connection_count}")

    async def broadcast(self, message: str):
        disconnected_clients = []
        for client_id, connection in self.active_connections.items():
            try:
                await connection.send_text(message)
            except Exception as e:
                logger.error(f"Error broadcasting to {client_id}: {e}")
                disconnected_clients.append(client_id)
        for client_id in disconnected_clients:
            self.disconnect(client_id)

    def get_active_connections(self):
        return {
            "active_connections": self.connection_count,
            "client_ids": list(self.active_connections.keys())
        }

    def initiate_shutdown(self):
        self.shutdown_initiated = True
        self.shutdown_start_time = time.time()
        logger.info("Shutdown initiated. Waiting for clients to disconnect...")

    def should_force_shutdown(self):
        if not self.shutdown_initiated:
            return False
        return time.time() - self.shutdown_start_time > 1800


class BroadcastMessage(BaseModel):
    message: str


async def periodic_notifications():
    while not manager.shutdown_initiated:
        await asyncio.sleep(10)
        if not manager.shutdown_initiated and manager.connection_count > 0:
            notification = json.dumps({"timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                                       "message": f"Periodic notification - {manager.connection_count}"
                                                  f" active connections", "type": "periodic_notification"})
            await manager.broadcast(notification)


async def shutdown_notifications():
    while manager.shutdown_initiated and manager.connection_count > 0 and not manager.should_force_shutdown():
        await asyncio.sleep(10)
        remaining_time = max(0, 1800 - (time.time() - manager.shutdown_start_time))
        notification = json.dumps({"type": "shutdown_notification", "time_left": f"{remaining_time:.1f}s",
                                   "message": f"Shutdown notification - {manager.connection_count} active connections"})
        await manager.broadcast(notification)


async def shutdown_process():
    logger.info("Starting shutdown process...")
    notifications_task = asyncio.create_task(shutdown_notifications())
    if manager.connection_count > 0:
        shutdown_message = json.dumps({"type": "server_shutdown_initiated", "timeout_minutes": 30,
                                       "message": "Server is shutting down. Please save your work and disconnect.",
                                       "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        await manager.broadcast(shutdown_message)
        logger.info(f"Shutdown notification sent to {manager.connection_count} connections")

    while manager.connection_count > 0 and not manager.should_force_shutdown():
        remaining_time = 1800 - (time.time() - manager.shutdown_start_time)
        logger.info(
            f"Waiting for {manager.connection_count} connections to close. Time remaining: {remaining_time:.1f}s")
        await asyncio.sleep(5)

    if manager.connection_count > 0:
        force_disconnect_message = json.dumps({"type": "server_force_shutdown", "reason": "timeout_exceeded",
                                               "message": "Server is force shutting down after 30 minutes. Connection"
                                                          " will be closed immediately.",
                                               "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        await manager.broadcast(force_disconnect_message)
        logger.warning(f"Force shutdown notification sent to {manager.connection_count} connections")

        await asyncio.sleep(2)

        logger.warning(f"Force shutdown after timeout. {manager.connection_count} connections were closed forcefully.")
    else:
        logger.info("All connections closed.")
    if not notifications_task.done():
        notifications_task.cancel()
    logger.info("Shutting down server...")
    import os
    os._exit(0)


def signal_handler(signum, frame):
    logger.info(f"Received signal {signum}. Initiating shutdown...")
    if not manager.shutdown_initiated:
        manager.initiate_shutdown()
        try:
            if 'main_event_loop' in globals() and main_event_loop is not None:
                asyncio.run_coroutine_threadsafe(shutdown_process(), main_event_loop)
            else:
                asyncio.get_event_loop().create_task(shutdown_process())
        except RuntimeError:
            try:
                loop = asyncio.new_event_loop()
                loop.run_until_complete(shutdown_process())
            finally:
                loop.close()
    else:
        logger.info("Shutdown already in progress...")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting WebSocket server...")
    global main_event_loop
    main_event_loop = asyncio.get_running_loop()
    periodic_task = asyncio.create_task(periodic_notifications())
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    yield

    logger.info("Shutting down WebSocket server...")
    periodic_task.cancel()
    while manager.connection_count > 0 and not manager.should_force_shutdown():
        remaining_time = 1800 - (time.time() - manager.shutdown_start_time)
        logger.info(f"Waiting for {manager.connection_count} connections to close. "
                    f"Time remaining: {remaining_time:.1f}s")
        await asyncio.sleep(5)
    if manager.connection_count > 0:
        logger.warning(f"Force shutdown after timeout")
    else:
        logger.info("All connections closed.")


app = FastAPI(title="WebSocket Notification Server", lifespan=lifespan)
manager = ConnectionManager()
main_event_loop = None


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    client_id = f"client_{int(time.time() * 1000)}"
    accepted = await manager.connect(websocket, client_id)
    if not accepted:
        return
    try:
        while True:
            if manager.should_force_shutdown():
                logger.warning("Force shutdown after 30 minutes. Closing remaining connections.")
                break
            try:
                await asyncio.wait_for(websocket.receive_text(), timeout=1.0)
            except asyncio.TimeoutError:
                pass
            except WebSocketDisconnect:
                break
    finally:
        manager.disconnect(client_id)


@app.get("/active")
async def get_active_connections():
    return manager.get_active_connections()


@app.post("/broadcast")
async def broadcast_message(broadcast_data: BroadcastMessage):
    if manager.shutdown_initiated:
        return JSONResponse(status_code=503, content={"message": "Server is shutting down. Cannot broadcast messages."})
    await manager.broadcast(json.dumps({"type": "broadcast_notification", "message": broadcast_data.message,
                                        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}))
    return {"message": "Broadcast sent successfully"}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
