"""
Email Consumer Worker for Email Streamer.
Consumes email messages from Redis stream and processes them.
"""

import asyncio
import logging
from datetime import datetime
from typing import List, Optional, Callable, Any
import json
import re

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
from src.utils.settings import get_settings
from src.utils.schemas import StreamMessage, EmailData, EmailStatus, ConsumerStats, EmailEvent, ThreatAssessment
from src.stream.redis_stream import RedisStreamClient

logger = logging.getLogger(__name__)

def analyze_email_threat(email_data: dict, phishing_keywords: list) -> dict:
    """Analyze email for phishing threats and return threat assessment."""
    subject = email_data.get("subject", "").lower()
    body_preview = email_data.get("body_preview", "").lower()
    
    # Combine subject and body for analysis
    combined_text = f"{subject} {body_preview}"
    
    # Count phishing keyword matches
    keyword_matches = 0
    matched_keywords = []
    
    for keyword in phishing_keywords:
        if keyword.lower() in combined_text:
            keyword_matches += 1
            matched_keywords.append(keyword)
    
    # Calculate threat score
    if keyword_matches >= 2:  # High risk
        threat_score = 90
        ml_class = "phishing"
    elif keyword_matches == 1:  # Medium risk
        threat_score = 50
        ml_class = "suspicious"
    else:  # Low risk
        threat_score = 5
        ml_class = "benign"
    
    # Simulate SPF and DKIM results (random for demo)
    import random
    spf_pass = random.choice([True, True, False])  # 67% pass rate
    dkim_pass = random.choice([True, True, True, False])  # 75% pass rate
    
    # Simulate domain reputation (higher is better)
    domain_reputation = random.uniform(0.3, 0.9)
    
    return {
        "spf_pass": spf_pass,
        "dkim_pass": dkim_pass,
        "domain_reputation": round(domain_reputation, 3),
        "ml_class": ml_class,
        "threat_score": threat_score,
        "keyword_matches": keyword_matches,
        "matched_keywords": matched_keywords
    }

async def consume_loop():
    """Consume loop that reads from emails.raw, analyzes threats, and sends to emails.processed."""
    redis_client = RedisStreamClient()
    
    # Keywords for threat detection
    phishing_keywords = [
        "verify", "password", "urgent", "immediately", "suspended", "expired",
        "click here", "verify account", "reset password", "update payment",
        "congratulations", "winner", "free money", "limited time", "act now",
        "verify email", "confirm identity", "security alert", "unusual activity"
    ]
    
    try:
        await redis_client.connect()
        print("✅ Connected to Redis")
        print("🔄 Started email consumer loop")
        
        # First, read all existing messages
        print("📖 Reading existing messages from emails.raw...")
        messages = await redis_client.xread("emails.raw", "0-0", 1000, 100)
        print(f"📧 Found {len(messages)} existing messages")
        
        # Process existing messages
        for message in messages:
            try:
                email_data = message["data"]
                threat_assessment = analyze_email_threat(email_data, phishing_keywords)
                
                processed_event = {
                    "original_event": email_data,
                    "threat_assessment": threat_assessment,
                    "processed_at": datetime.utcnow().isoformat(),
                    "processor": "email_consumer_v1"
                }
                
                await redis_client.xadd("emails.processed", processed_event)
                print(f"✅ Processed email {email_data.get('event_id', 'unknown')} with threat score {threat_assessment['threat_score']}")
                
            except Exception as e:
                print(f"❌ Error processing message: {e}")
                continue
        
        print("🔄 Now monitoring for new messages...")
        
        # Now monitor for new messages
        while True:
            try:
                # Read new messages (use $ to get only new ones)
                messages = await redis_client.xread("emails.raw", "$", 5000, 10)
                
                for message in messages:
                    try:
                        # Parse the email event data
                        email_data = message["data"]
                        
                        # Analyze the email for threats
                        threat_assessment = analyze_email_threat(email_data, phishing_keywords)
                        
                        # Create processed email event
                        processed_event = {
                            "original_event": email_data,
                            "threat_assessment": threat_assessment,
                            "processed_at": datetime.utcnow().isoformat(),
                            "processor": "email_consumer_v1"
                        }
                        
                        # Send to emails.processed stream
                        await redis_client.xadd("emails.processed", processed_event)
                        
                        logger.info(f"Processed email {email_data.get('event_id', 'unknown')} with threat score {threat_assessment['threat_score']}")
                        
                    except Exception as e:
                        logger.error(f"Error processing individual message: {e}")
                        continue
                
                # Small delay to prevent excessive CPU usage
                await asyncio.sleep(0.1)
                
            except Exception as e:
                logger.error(f"Error in consume loop: {e}")
                await asyncio.sleep(1)  # Wait before retrying
                
    except Exception as e:
        logger.error(f"Failed to start consume loop: {e}")
        raise
    finally:
        await redis_client.disconnect()

if __name__ == "__main__":
    # Run the consume loop when executed directly
    asyncio.run(consume_loop())

class EmailConsumer:
    """Consumes and processes email messages from Redis stream."""
    
    def __init__(self, consumer_name: Optional[str] = None):
        self.settings = get_settings()
        self.redis_manager = RedisStreamManager()
        self.consumer_name = consumer_name or self.settings.redis_consumer_name
        
        # Consumer state
        self.is_consuming = False
        self.total_emails_processed = 0
        self.start_time: Optional[datetime] = None
        self.last_processed_time: Optional[datetime] = None
        self.error_count = 0
        self.processing_rate = 0.0
        
        # Processing callbacks
        self.email_processor: Optional[Callable[[EmailData], Any]] = None
        self.error_handler: Optional[Callable[[Exception, StreamMessage], None]] = None
        
        # Statistics tracking
        self._processed_times = []
        self._max_processing_times = 100  # Keep last 100 processing times for rate calculation
    
    def set_email_processor(self, processor: Callable[[EmailData], Any]) -> None:
        """Set the email processing function."""
        self.email_processor = processor
    
    def set_error_handler(self, handler: Callable[[Exception, StreamMessage], None]) -> None:
        """Set the error handling function."""
        self.error_handler = handler
    
    async def start_consuming(self) -> None:
        """Start consuming messages from the stream."""
        if self.is_consuming:
            logger.warning(f"Consumer {self.consumer_name} is already running")
            return
        
        try:
            # Connect to Redis
            await self.redis_manager.connect()
            
            self.is_consuming = True
            self.start_time = datetime.utcnow()
            self.total_emails_processed = 0
            self.error_count = 0
            
            logger.info(f"Started consumer: {self.consumer_name}")
            
            # Start consumption loop
            asyncio.create_task(self._consumption_loop())
            
        except Exception as e:
            logger.error(f"Failed to start consumer {self.consumer_name}: {e}")
            self.is_consuming = False
            raise
    
    async def stop_consuming(self) -> None:
        """Stop consuming messages."""
        if not self.is_consuming:
            logger.warning(f"Consumer {self.consumer_name} is not running")
            return
        
        self.is_consuming = False
        logger.info(f"Stopped consumer: {self.consumer_name}")
        
        # Disconnect from Redis
        await self.redis_manager.disconnect()
    
    async def _consumption_loop(self) -> None:
        """Main consumption loop."""
        while self.is_consuming:
            try:
                # Read messages from consumer group
                messages = await self.redis_manager.read_from_consumer_group(
                    count=self.settings.consumer_batch_size
                )
                
                if not messages:
                    # No messages available, wait a bit
                    await asyncio.sleep(0.1)
                    continue
                
                # Process messages
                await self._process_messages(messages)
                
            except Exception as e:
                logger.error(f"Error in consumption loop for {self.consumer_name}: {e}")
                self.error_count += 1
                
                # If too many errors, stop consuming
                if self.error_count > 10:
                    logger.error(f"Too many errors for consumer {self.consumer_name}, stopping")
                    await self.stop_consuming()
                    break
                
                # Wait before retrying
                await asyncio.sleep(5)
    
    async def _process_messages(self, messages: List[StreamMessage]) -> None:
        """Process a batch of messages."""
        for message in messages:
            try:
                # Process the email
                await self._process_single_message(message)
                
                # Acknowledge the message
                await self.redis_manager.acknowledge_message(message.message_id)
                
                # Update statistics
                self.total_emails_processed += 1
                self.last_processed_time = datetime.utcnow()
                self._update_processing_rate()
                
                logger.debug(f"Processed email {message.email_data.id}")
                
            except Exception as e:
                logger.error(f"Failed to process message {message.message_id}: {e}")
                self.error_count += 1
                
                # Call error handler if set
                if self.error_handler:
                    try:
                        self.error_handler(e, message)
                    except Exception as handler_error:
                        logger.error(f"Error in error handler: {handler_error}")
    
    async def _process_single_message(self, message: StreamMessage) -> None:
        """Process a single message."""
        email_data = message.email_data
        
        # Update email status to processing
        email_data.status = EmailStatus.SENT
        
        # Call the email processor if set
        if self.email_processor:
            try:
                await self._call_processor(email_data)
            except Exception as e:
                logger.error(f"Error in email processor: {e}")
                email_data.status = EmailStatus.FAILED
                raise
        
        # Simulate email processing (e.g., sending to SMTP server)
        await self._simulate_email_processing(email_data)
        
        # Update status to delivered
        email_data.status = EmailStatus.DELIVERED
    
    async def _call_processor(self, email_data: EmailData) -> None:
        """Call the email processor function."""
        if asyncio.iscoroutinefunction(self.email_processor):
            await self.email_processor(email_data)
        else:
            self.email_processor(email_data)
    
    async def _simulate_email_processing(self, email_data: EmailData) -> None:
        """Simulate email processing (e.g., SMTP sending)."""
        # Simulate processing time
        processing_time = 0.1 + (hash(email_data.id) % 100) / 1000  # 0.1 to 0.2 seconds
        await asyncio.sleep(processing_time)
        
        # Simulate occasional failures
        if hash(email_data.id) % 100 < 2:  # 2% failure rate
            raise Exception("Simulated email sending failure")
    
    def _update_processing_rate(self) -> None:
        """Update the processing rate calculation."""
        now = datetime.utcnow()
        self._processed_times.append(now)
        
        # Keep only the last N processing times
        if len(self._processed_times) > self._max_processing_times:
            self._processed_times = self._processed_times[-self._max_processing_times:]
        
        # Calculate rate over the last minute
        if len(self._processed_times) > 1:
            time_diff = (self._processed_times[-1] - self._processed_times[0]).total_seconds()
            if time_diff > 0:
                self.processing_rate = len(self._processed_times) / time_diff
    
    async def get_consumer_stats(self) -> ConsumerStats:
        """Get consumer statistics."""
        uptime = 0
        if self.start_time:
            uptime = (datetime.utcnow() - self.start_time).total_seconds()
        
        return ConsumerStats(
            consumer_name=self.consumer_name,
            is_consuming=self.is_consuming,
            total_emails_processed=self.total_emails_processed,
            start_time=self.start_time,
            last_processed_time=self.last_processed_time,
            error_count=self.error_count,
            processing_rate=self.processing_rate
        )
    
    async def reset_stats(self) -> None:
        """Reset consumer statistics."""
        self.total_emails_processed = 0
        self.error_count = 0
        self.start_time = None
        self.last_processed_time = None
        self.processing_rate = 0.0
        self._processed_times = []
        logger.info(f"Reset statistics for consumer: {self.consumer_name}")

class EmailConsumerManager:
    """Manages multiple email consumers."""
    
    def __init__(self):
        self.consumers: List[EmailConsumer] = []
        self.is_running = False
    
    def add_consumer(self, consumer_name: str) -> EmailConsumer:
        """Add a new consumer."""
        consumer = EmailConsumer(consumer_name)
        self.consumers.append(consumer)
        return consumer
    
    async def start_all_consumers(self) -> None:
        """Start all consumers."""
        if self.is_running:
            logger.warning("Consumer manager is already running")
            return
        
        self.is_running = True
        logger.info(f"Starting {len(self.consumers)} consumers")
        
        for consumer in self.consumers:
            try:
                await consumer.start_consuming()
            except Exception as e:
                logger.error(f"Failed to start consumer {consumer.consumer_name}: {e}")
    
    async def stop_all_consumers(self) -> None:
        """Stop all consumers."""
        if not self.is_running:
            logger.warning("Consumer manager is not running")
            return
        
        logger.info(f"Stopping {len(self.consumers)} consumers")
        
        for consumer in self.consumers:
            try:
                await consumer.stop_consuming()
            except Exception as e:
                logger.error(f"Failed to stop consumer {consumer.consumer_name}: {e}")
        
        self.is_running = False
    
    async def get_all_stats(self) -> List[ConsumerStats]:
        """Get statistics for all consumers."""
        stats = []
        for consumer in self.consumers:
            try:
                consumer_stats = await consumer.get_consumer_stats()
                stats.append(consumer_stats)
            except Exception as e:
                logger.error(f"Failed to get stats for consumer {consumer.consumer_name}: {e}")
        
        return stats
