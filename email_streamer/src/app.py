"""
FastAPI Email Streamer Application
Main application entry point for the email streaming service.
"""

import asyncio
import json
import logging
from typing import List
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import os
from pathlib import Path

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
from src.utils.settings import get_settings
from src.stream.redis_stream import RedisStreamClient

# Initialize FastAPI app
app = FastAPI(
    title="Email Streamer",
    description="A FastAPI application for streaming email data using Redis",
    version="1.0.0"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Get settings
settings = get_settings()

# Initialize Redis stream client
redis_client = RedisStreamClient()

# WebSocket connection manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        logging.info(f"WebSocket connected. Total connections: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
        logging.info(f"WebSocket disconnected. Total connections: {len(self.active_connections)}")

    async def send_personal_message(self, message: str, websocket: WebSocket):
        try:
            await websocket.send_text(message)
        except Exception as e:
            logging.error(f"Error sending personal message: {e}")
            self.disconnect(websocket)

    async def broadcast(self, message: str):
        disconnected = []
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except Exception as e:
                logging.error(f"Error broadcasting message: {e}")
                disconnected.append(connection)
        
        # Remove disconnected connections
        for connection in disconnected:
            self.disconnect(connection)

manager = ConnectionManager()

# Background task to read from Redis stream
async def background_redis_reader():
    """Background task that continuously reads from Redis stream and broadcasts to WebSocket clients."""
    logging.info("Starting background Redis reader")
    
    while True:
        try:
            # Read messages from the "emails.processed" stream
            messages = await redis_client.xread("emails.processed", "$", 1000, 10)
            
            if messages and manager.active_connections:
                for message in messages:
                    # Broadcast each message to all connected clients
                    await manager.broadcast(json.dumps(message))
                    logging.debug(f"Broadcasted message {message['message_id']} to {len(manager.active_connections)} clients")
            
            # Small delay to prevent excessive CPU usage
            await asyncio.sleep(0.1)
            
        except Exception as e:
            logging.error(f"Error in background Redis reader: {e}")
            await asyncio.sleep(1)  # Wait before retrying

# Mount static files
app.mount("/static", StaticFiles(directory="public"), name="static")

@app.get("/", response_class=HTMLResponse)
async def read_root():
    """Serve the main HTML page."""
    html_file = Path("public/index.html")
    if html_file.exists():
        return HTMLResponse(content=html_file.read_text())
    return HTMLResponse(content="<h1>Email Streamer API</h1><p>API is running!</p>")

@app.get("/healthz")
async def health_check():
    """Health check endpoint that pings Redis."""
    try:
        await redis_client.connect()
        await redis_client.redis_client.ping()
        await redis_client.disconnect()
        return {"status": "healthy", "service": "email_streamer", "redis": "connected"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Redis connection failed: {str(e)}")

@app.websocket("/ws/emails")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for email streaming."""
    await manager.connect(websocket)
    try:
        while True:
            # Keep the connection alive and handle any incoming messages
            data = await websocket.receive_text()
            # Echo back the received message (optional)
            await manager.send_personal_message(f"Echo: {data}", websocket)
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        logging.error(f"WebSocket error: {e}")
        manager.disconnect(websocket)

@app.on_event("startup")
async def startup_event():
    """Start background tasks when the application starts."""
    logging.info("Starting FastAPI application")
    # Start the background Redis reader task
    asyncio.create_task(background_redis_reader())

@app.on_event("shutdown")
async def shutdown_event():
    """Clean up when the application shuts down."""
    logging.info("Shutting down FastAPI application")
    await redis_client.disconnect()

if __name__ == "__main__":
    uvicorn.run(
        "app:app",
        host="0.0.0.0",
        port=8000,
        reload=True
    )
