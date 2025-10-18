"""
Pydantic schemas for the Email Streamer application.
Defines data models for email data and API responses.
"""

from pydantic import BaseModel, EmailStr, Field
from typing import Optional, List, Dict, Any
from datetime import datetime
from enum import Enum

class EmailPriority(str, Enum):
    """Email priority levels."""
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"
    URGENT = "urgent"

class EmailStatus(str, Enum):
    """Email status values."""
    PENDING = "pending"
    SENT = "sent"
    DELIVERED = "delivered"
    FAILED = "failed"
    BOUNCED = "bounced"

class EmailData(BaseModel):
    """Schema for email data."""
    id: str = Field(..., description="Unique email identifier")
    from_email: EmailStr = Field(..., description="Sender email address")
    to_email: EmailStr = Field(..., description="Recipient email address")
    subject: str = Field(..., description="Email subject")
    body: str = Field(..., description="Email body content")
    priority: EmailPriority = Field(default=EmailPriority.NORMAL, description="Email priority")
    status: EmailStatus = Field(default=EmailStatus.PENDING, description="Email status")
    created_at: datetime = Field(default_factory=datetime.utcnow, description="Creation timestamp")
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="Additional metadata")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class StreamMessage(BaseModel):
    """Schema for Redis stream messages."""
    stream_name: str = Field(..., description="Redis stream name")
    message_id: str = Field(..., description="Redis message ID")
    email_data: EmailData = Field(..., description="Email data payload")
    timestamp: datetime = Field(default_factory=datetime.utcnow, description="Message timestamp")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class StreamStats(BaseModel):
    """Schema for stream statistics."""
    stream_name: str = Field(..., description="Redis stream name")
    total_messages: int = Field(..., description="Total number of messages in stream")
    first_message_id: Optional[str] = Field(None, description="ID of first message")
    last_message_id: Optional[str] = Field(None, description="ID of last message")
    memory_usage: Optional[int] = Field(None, description="Memory usage in bytes")
    length: int = Field(..., description="Current stream length")

class ProducerStats(BaseModel):
    """Schema for producer statistics."""
    is_producing: bool = Field(..., description="Whether producer is currently running")
    total_emails_sent: int = Field(..., description="Total emails sent by producer")
    start_time: Optional[datetime] = Field(None, description="Producer start time")
    last_email_time: Optional[datetime] = Field(None, description="Time of last email sent")
    error_count: int = Field(default=0, description="Number of errors encountered")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class ConsumerStats(BaseModel):
    """Schema for consumer statistics."""
    consumer_name: str = Field(..., description="Consumer name")
    is_consuming: bool = Field(..., description="Whether consumer is currently running")
    total_emails_processed: int = Field(..., description="Total emails processed")
    start_time: Optional[datetime] = Field(None, description="Consumer start time")
    last_processed_time: Optional[datetime] = Field(None, description="Time of last email processed")
    error_count: int = Field(default=0, description="Number of errors encountered")
    processing_rate: Optional[float] = Field(None, description="Emails processed per second")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class APIResponse(BaseModel):
    """Generic API response schema."""
    success: bool = Field(..., description="Whether the operation was successful")
    message: str = Field(..., description="Response message")
    data: Optional[Dict[str, Any]] = Field(None, description="Response data")
    timestamp: datetime = Field(default_factory=datetime.utcnow, description="Response timestamp")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class ErrorResponse(BaseModel):
    """Error response schema."""
    success: bool = Field(default=False, description="Always false for errors")
    error: str = Field(..., description="Error message")
    error_code: Optional[str] = Field(None, description="Error code")
    timestamp: datetime = Field(default_factory=datetime.utcnow, description="Error timestamp")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class EmailEvent(BaseModel):
    """Schema for email events."""
    event_id: str = Field(..., description="Unique event identifier")
    source: str = Field(..., description="Source of the email event")
    msg_id: str = Field(..., description="Email message ID")
    from_addr: EmailStr = Field(..., description="Sender email address")
    to_addrs: List[EmailStr] = Field(..., description="List of recipient email addresses")
    subject: str = Field(..., description="Email subject")
    received_at: datetime = Field(..., description="When the email was received")
    body_preview: str = Field(..., description="Preview of email body content")
    labels: List[str] = Field(default=[], description="Email labels")
    raw_headers: str = Field(..., description="Raw email headers")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class ThreatAssessment(BaseModel):
    """Schema for email threat assessment."""
    spf_pass: bool = Field(..., description="SPF authentication result")
    dkim_pass: bool = Field(..., description="DKIM authentication result")
    domain_reputation: float = Field(..., description="Domain reputation score (0-1)")
    ml_class: str = Field(..., description="Machine learning classification result")
    threat_score: float = Field(..., description="Threat score (0-100)")
