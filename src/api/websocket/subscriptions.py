"""
WebSocket subscription handlers for Market Firehose System.

Provides real-time article streaming to connected clients.
"""

import asyncio
import json
from datetime import datetime
from typing import Any, Dict, List, Optional, Set
from uuid import UUID

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Query, Depends
import redis.asyncio as redis
import structlog

from src.config import settings
from src.db.database import get_db_session
from src.db.repositories.subscriber_repo import SubscriberRepository
from src.services.publisher import ArticlePublisher

logger = structlog.get_logger(__name__)

router = APIRouter(tags=["WebSocket"])


class ConnectionManager:
    """
    Manages WebSocket connections and message distribution.
    
    Features:
    - Connection tracking per subscriber
    - Redis pub/sub integration
    - Heartbeat monitoring
    - Graceful disconnection handling
    """
    
    def __init__(self):
        self.active_connections: Dict[str, Set[WebSocket]] = {}  # channel -> connections
        self._redis: Optional[redis.Redis] = None
        self._pubsub: Optional[redis.client.PubSub] = None
        self._listener_task: Optional[asyncio.Task] = None
    
    async def initialize(self) -> None:
        """Initialize Redis pub/sub listener."""
        self._redis = redis.from_url(settings.redis.url, decode_responses=True)
        self._pubsub = self._redis.pubsub()
        
        # Subscribe to article channel
        await self._pubsub.subscribe(ArticlePublisher.PUBSUB_CHANNEL)
        
        # Start listener task
        self._listener_task = asyncio.create_task(self._listen_pubsub())
        
        logger.info("WebSocket connection manager initialized")
    
    async def close(self) -> None:
        """Close connections and cleanup."""
        if self._listener_task:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass
        
        if self._pubsub:
            await self._pubsub.unsubscribe()
            await self._pubsub.close()
        
        if self._redis:
            await self._redis.close()
        
        # Close all WebSocket connections
        for connections in self.active_connections.values():
            for ws in connections:
                try:
                    await ws.close()
                except Exception:
                    pass
        
        self.active_connections.clear()
        logger.info("WebSocket connection manager closed")
    
    async def connect(
        self,
        websocket: WebSocket,
        channels: List[str] = None,
    ) -> None:
        """
        Accept a new WebSocket connection.
        
        Args:
            websocket: WebSocket connection
            channels: Channels to subscribe to (default: ["all"])
        """
        await websocket.accept()
        
        channels = channels or ["all"]
        
        for channel in channels:
            if channel not in self.active_connections:
                self.active_connections[channel] = set()
            self.active_connections[channel].add(websocket)
        
        logger.debug(f"WebSocket connected to channels: {channels}")
        
        # Send welcome message
        await websocket.send_json({
            "type": "connected",
            "channels": channels,
            "timestamp": datetime.utcnow().isoformat(),
        })
    
    def disconnect(self, websocket: WebSocket) -> None:
        """Remove a WebSocket connection."""
        for channel, connections in list(self.active_connections.items()):
            connections.discard(websocket)
            if not connections:
                del self.active_connections[channel]
        
        logger.debug("WebSocket disconnected")
    
    async def broadcast(
        self,
        message: Dict[str, Any],
        channels: List[str] = None,
    ) -> int:
        """
        Broadcast a message to connected clients.
        
        Args:
            message: Message to send
            channels: Channels to broadcast to (default: ["all"])
        
        Returns:
            Number of clients messaged
        """
        channels = channels or ["all"]
        sent_count = 0
        dead_connections = []
        
        for channel in channels:
            connections = self.active_connections.get(channel, set())
            
            for ws in connections:
                try:
                    await ws.send_json(message)
                    sent_count += 1
                except Exception:
                    dead_connections.append((channel, ws))
        
        # Clean up dead connections
        for channel, ws in dead_connections:
            self.active_connections.get(channel, set()).discard(ws)
        
        return sent_count
    
    async def _listen_pubsub(self) -> None:
        """Listen for Redis pub/sub messages and broadcast to WebSockets."""
        try:
            async for message in self._pubsub.listen():
                if message["type"] == "message":
                    try:
                        data = json.loads(message["data"])
                        
                        # Determine channels based on article sectors
                        channels = ["all"]
                        if data.get("data", {}).get("sectors"):
                            for sector in data["data"]["sectors"]:
                                channels.append(sector.get("sector_slug", ""))
                        
                        await self.broadcast(data, channels)
                        
                    except json.JSONDecodeError:
                        logger.warning("Invalid JSON in pub/sub message")
                    except Exception as e:
                        logger.error(f"Error broadcasting message: {e}")
                        
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Pub/sub listener error: {e}")


# Global connection manager
manager = ConnectionManager()


@router.websocket("/ws/subscribe")
async def websocket_subscribe(
    websocket: WebSocket,
    channels: str = Query(default="all"),
    api_key: Optional[str] = Query(default=None),
):
    """
    WebSocket endpoint for real-time article streaming.
    
    Connect and receive articles as they are processed.
    
    Query Parameters:
    - channels: Comma-separated list of channels (sector slugs or "all")
    - api_key: Optional API key for authenticated access
    
    Message Types Received:
    - connected: Connection confirmation
    - article: New processed article
    - heartbeat: Keep-alive ping
    """
    # Parse channels
    channel_list = [c.strip() for c in channels.split(",")]
    
    # Validate API key if provided
    # (simplified - in production would check against subscriber)
    
    await manager.connect(websocket, channel_list)
    
    try:
        # Keep connection alive and handle incoming messages
        while True:
            try:
                # Wait for client messages with timeout for heartbeat
                data = await asyncio.wait_for(
                    websocket.receive_json(),
                    timeout=30.0,
                )
                
                # Handle client messages
                if data.get("type") == "ping":
                    await websocket.send_json({
                        "type": "pong",
                        "timestamp": datetime.utcnow().isoformat(),
                    })
                elif data.get("type") == "subscribe":
                    # Add to new channels
                    new_channels = data.get("channels", [])
                    for channel in new_channels:
                        if channel not in manager.active_connections:
                            manager.active_connections[channel] = set()
                        manager.active_connections[channel].add(websocket)
                    await websocket.send_json({
                        "type": "subscribed",
                        "channels": new_channels,
                    })
                elif data.get("type") == "unsubscribe":
                    # Remove from channels
                    remove_channels = data.get("channels", [])
                    for channel in remove_channels:
                        manager.active_connections.get(channel, set()).discard(websocket)
                    await websocket.send_json({
                        "type": "unsubscribed",
                        "channels": remove_channels,
                    })
                    
            except asyncio.TimeoutError:
                # Send heartbeat
                await websocket.send_json({
                    "type": "heartbeat",
                    "timestamp": datetime.utcnow().isoformat(),
                })
                
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        manager.disconnect(websocket)


@router.get("/ws/stats")
async def websocket_stats():
    """Get WebSocket connection statistics."""
    channel_counts = {
        channel: len(connections)
        for channel, connections in manager.active_connections.items()
    }
    
    return {
        "total_connections": sum(channel_counts.values()),
        "channels": channel_counts,
    }


async def init_websocket_manager() -> None:
    """Initialize the WebSocket manager (call on startup)."""
    await manager.initialize()


async def close_websocket_manager() -> None:
    """Close the WebSocket manager (call on shutdown)."""
    await manager.close()

