"""
Redis Stream Manager for Email Streamer.
Handles Redis Stream operations for email data streaming.
"""

import asyncio
import json
import logging
from typing import List, Dict, Any, Optional, Tuple
from datetime import datetime
import redis.asyncio as redis
from redis.asyncio import Redis

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
from src.utils.settings import get_settings

logger = logging.getLogger(__name__)

class RedisStreamClient:
    """Async Redis Stream Client using redis.asyncio."""
    
    def __init__(self):
        self.settings = get_settings()
        self.redis_client: Optional[Redis] = None
        
    async def connect(self) -> None:
        """Establish connection to Redis using the Redis URL from settings."""
        try:
            self.redis_client = redis.from_url(
                self.settings.redis_url,
                decode_responses=True
            )
            await self.redis_client.ping()
            logger.info("Connected to Redis successfully")
            
        except Exception as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise
    
    async def disconnect(self) -> None:
        """Close Redis connection."""
        if self.redis_client:
            await self.redis_client.close()
            logger.info("Disconnected from Redis")
    
    async def xadd(self, stream: str, data: dict) -> str:
        """Publish JSON data to Redis stream."""
        if not self.redis_client:
            await self.connect()
        
        try:
            # Convert data to JSON string for storage
            json_data = json.dumps(data)
            
            # Add to stream with JSON data
            message_id = await self.redis_client.xadd(
                stream,
                {"data": json_data}
            )
            
            logger.debug(f"Added data to stream {stream} with ID: {message_id}")
            return message_id
            
        except Exception as e:
            logger.error(f"Failed to add data to stream {stream}: {e}")
            raise
    
    async def xread(self, stream: str, last_id: str = "0-0", block_ms: int = 5000, count: int = 10) -> List[Dict[str, Any]]:
        """Consume messages from Redis stream."""
        if not self.redis_client:
            await self.connect()
        
        try:
            # Read messages from stream
            messages = await self.redis_client.xread(
                {stream: last_id},
                count=count,
                block=block_ms
            )
            
            # Parse messages and return as list of dictionaries
            parsed_messages = []
            for stream_name, stream_messages_data in messages:
                for message_id, fields in stream_messages_data:
                    try:
                        # Parse JSON data
                        json_data = fields.get("data", "{}")
                        data = json.loads(json_data)
                        
                        message = {
                            "stream": stream_name.decode() if isinstance(stream_name, bytes) else stream_name,
                            "message_id": message_id.decode() if isinstance(message_id, bytes) else message_id,
                            "data": data
                        }
                        parsed_messages.append(message)
                        
                    except json.JSONDecodeError as e:
                        logger.error(f"Failed to parse JSON data for message {message_id}: {e}")
                        continue
            
            logger.debug(f"Read {len(parsed_messages)} messages from stream {stream}")
            return parsed_messages
            
        except Exception as e:
            logger.error(f"Failed to read messages from stream {stream}: {e}")
            raise
    
    async def __aenter__(self):
        """Async context manager entry."""
        await self.connect()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.disconnect()
