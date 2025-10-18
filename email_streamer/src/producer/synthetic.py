"""
Synthetic Email Producer for Email Streamer.
Generates synthetic email data and streams it to Redis.
"""

import asyncio
import logging
import random
import uuid
from datetime import datetime
from typing import List, Optional
import faker

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
from src.utils.settings import get_settings
from src.utils.schemas import EmailEvent, EmailData, EmailPriority, EmailStatus
from src.stream.redis_stream import RedisStreamClient

logger = logging.getLogger(__name__)

class SyntheticEmailProducer:
    """Produces synthetic email data and streams it to Redis."""
    
    def __init__(self):
        self.settings = get_settings()
        self.redis_manager = RedisStreamManager()
        self.fake = faker.Faker()
        
        # Producer state
        self.is_producing = False
        self.total_emails_sent = 0
        self.start_time: Optional[datetime] = None
        self.last_email_time: Optional[datetime] = None
        self.error_count = 0
        
        # Email generation settings
        self.email_domains = self.settings.synthetic_email_domains
        self.subject_templates = self.settings.synthetic_subject_templates
        
        # Email body templates
        self.body_templates = [
            "Hello {name},\n\nThis is an automated email regarding {subject}.\n\nPlease review the information and let us know if you have any questions.\n\nBest regards,\nThe Team",
            "Dear {name},\n\nWe hope this email finds you well. We wanted to reach out about {subject}.\n\nThank you for your attention to this matter.\n\nSincerely,\nSupport Team",
            "Hi {name},\n\nThis is a notification about {subject}.\n\nIf you have any concerns, please don't hesitate to contact us.\n\nRegards,\nNotification System",
            "Hello {name},\n\nWe're writing to inform you about {subject}.\n\nThis is an important update that requires your attention.\n\nThank you,\nThe Administration",
            "Dear {name},\n\nWe hope you're doing well. This email is about {subject}.\n\nPlease take a moment to review the details below.\n\nBest,\nCustomer Service"
        ]
    
    async def start_producing(self) -> None:
        """Start the email production process."""
        if self.is_producing:
            logger.warning("Producer is already running")
            return
        
        try:
            # Connect to Redis
            await self.redis_manager.connect()
            
            self.is_producing = True
            self.start_time = datetime.utcnow()
            self.total_emails_sent = 0
            self.error_count = 0
            
            logger.info("Started synthetic email producer")
            
            # Start production loop
            asyncio.create_task(self._production_loop())
            
        except Exception as e:
            logger.error(f"Failed to start producer: {e}")
            self.is_producing = False
            raise
    
    async def stop_producing(self) -> None:
        """Stop the email production process."""
        if not self.is_producing:
            logger.warning("Producer is not running")
            return
        
        self.is_producing = False
        logger.info("Stopped synthetic email producer")
        
        # Disconnect from Redis
        await self.redis_manager.disconnect()
    
    async def _production_loop(self) -> None:
        """Main production loop."""
        while self.is_producing:
            try:
                # Generate batch of emails
                batch_size = min(
                    self.settings.producer_batch_size,
                    self.settings.producer_max_emails - self.total_emails_sent
                    if self.settings.producer_max_emails else self.settings.producer_batch_size
                )
                
                if batch_size <= 0:
                    logger.info("Reached maximum email limit, stopping producer")
                    await self.stop_producing()
                    break
                
                emails = await self._generate_email_batch(batch_size)
                
                # Send to Redis stream
                await self.redis_manager.add_batch_to_stream(emails)
                
                self.total_emails_sent += len(emails)
                self.last_email_time = datetime.utcnow()
                
                logger.info(f"Produced {len(emails)} emails, total: {self.total_emails_sent}")
                
                # Wait before next batch
                await asyncio.sleep(self.settings.producer_delay_seconds)
                
            except Exception as e:
                logger.error(f"Error in production loop: {e}")
                self.error_count += 1
                
                # If too many errors, stop producing
                if self.error_count > 10:
                    logger.error("Too many errors, stopping producer")
                    await self.stop_producing()
                    break
                
                # Wait before retrying
                await asyncio.sleep(5)
    
    async def _generate_email_batch(self, count: int) -> List[EmailData]:
        """Generate a batch of synthetic emails."""
        emails = []
        
        for _ in range(count):
            try:
                email = await self._generate_single_email()
                emails.append(email)
            except Exception as e:
                logger.error(f"Failed to generate email: {e}")
                self.error_count += 1
        
        return emails
    
    async def _generate_single_email(self) -> EmailData:
        """Generate a single synthetic email."""
        # Generate random names and emails
        sender_name = self.fake.name()
        recipient_name = self.fake.name()
        
        sender_email = f"{self.fake.user_name()}@{random.choice(self.email_domains)}"
        recipient_email = f"{self.fake.user_name()}@{random.choice(self.email_domains)}"
        
        # Generate subject
        subject_template = random.choice(self.subject_templates)
        subject = f"{subject_template} - {self.fake.word().title()}"
        
        # Generate body
        body_template = random.choice(self.body_templates)
        body = body_template.format(
            name=recipient_name,
            subject=subject.lower()
        )
        
        # Generate metadata
        metadata = {
            "sender_name": sender_name,
            "recipient_name": recipient_name,
            "generated_at": datetime.utcnow().isoformat(),
            "template_used": subject_template,
            "priority_score": random.randint(1, 10)
        }
        
        # Create email data
        email_data = EmailData(
            id=str(uuid.uuid4()),
            from_email=sender_email,
            to_email=recipient_email,
            subject=subject,
            body=body,
            priority=random.choice(list(EmailPriority)),
            status=EmailStatus.PENDING,
            metadata=metadata
        )
        
        return email_data
    
    async def generate_single_email(self) -> EmailData:
        """Generate a single email on demand."""
        return await self._generate_single_email()
    
    async def get_producer_stats(self) -> dict:
        """Get producer statistics."""
        return {
            "is_producing": self.is_producing,
            "total_emails_sent": self.total_emails_sent,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "last_email_time": self.last_email_time.isoformat() if self.last_email_time else None,
            "error_count": self.error_count,
            "uptime_seconds": (datetime.utcnow() - self.start_time).total_seconds() if self.start_time else 0
        }
    
    async def reset_stats(self) -> None:
        """Reset producer statistics."""
        self.total_emails_sent = 0
        self.error_count = 0
        self.start_time = None
        self.last_email_time = None
        logger.info("Reset producer statistics")

async def send_synthetic(n=5):
    """Publish fake email events to Redis stream 'emails.raw' using RedisStreamClient."""
    fake = faker.Faker()
    
    # Initialize Redis client
    redis_client = RedisStreamClient()
    
    try:
        await redis_client.connect()
        logger.info(f"Publishing {n} synthetic email events to 'emails.raw' stream")
        
        for i in range(n):
            # Generate fake email event data
            email_event = {
                "event_id": str(uuid.uuid4()),
                "source": "synthetic_producer",
                "msg_id": f"msg_{i}_{int(datetime.utcnow().timestamp())}",
                "from_addr": fake.email(),
                "to_addrs": [fake.email() for _ in range(random.randint(1, 3))],
                "subject": fake.sentence(nb_words=6),
                "received_at": datetime.utcnow().isoformat(),
                "body_preview": fake.text(max_nb_chars=200),
                "labels": random.sample(["inbox", "important", "unread", "work", "personal"], k=random.randint(1, 3)),
                "raw_headers": f"From: {fake.email()}\nTo: {fake.email()}\nSubject: {fake.sentence(nb_words=4)}\nDate: {datetime.utcnow().strftime('%a, %d %b %Y %H:%M:%S +0000')}"
            }
            
            # Publish to Redis stream
            message_id = await redis_client.xadd("emails.raw", email_event)
            logger.debug(f"Published email event {email_event['event_id']} with message ID: {message_id}")
            
            # Small delay between messages
            await asyncio.sleep(0.1)
        
        logger.info(f"Successfully published {n} synthetic email events")
        
    except Exception as e:
        logger.error(f"Failed to publish synthetic email events: {e}")
        raise
    finally:
        await redis_client.disconnect()

if __name__ == "__main__":
    # Run send_synthetic when executed directly
    import asyncio
    asyncio.run(send_synthetic(5))
