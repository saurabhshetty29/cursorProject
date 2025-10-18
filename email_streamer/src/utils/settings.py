"""
Application settings and configuration management.
Handles environment variables and application configuration using pydantic.BaseSettings.
"""

from functools import lru_cache
from pydantic import Field
from pydantic_settings import BaseSettings
from typing import Optional

class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Redis configuration
    redis_url: str = Field(default="redis://localhost:6379/0", env="REDIS_URL")
    
    # IMAP configuration
    imap_host: str = Field(default="imap.gmail.com", env="IMAP_HOST")
    imap_user: str = Field(default="changeme", env="IMAP_USER")
    imap_password: str = Field(default="changeme", env="IMAP_PASSWORD")
    imap_poll_seconds: int = Field(default=5, env="IMAP_POLL_SECONDS")
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False

@lru_cache()
def get_settings() -> Settings:
    """Get cached application settings."""
    return Settings()

def get_redis_url() -> str:
    """Get Redis connection URL from settings."""
    settings = get_settings()
    return settings.redis_url

def get_imap_config() -> dict:
    """Get IMAP configuration dictionary."""
    settings = get_settings()
    return {
        "host": settings.imap_host,
        "user": settings.imap_user,
        "password": settings.imap_password,
        "poll_seconds": settings.imap_poll_seconds
    }
