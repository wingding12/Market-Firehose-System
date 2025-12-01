"""
Configuration management for Market Firehose System.

Uses pydantic-settings for type-safe environment variable loading.
"""

from functools import lru_cache
from typing import List, Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class DatabaseSettings(BaseSettings):
    """Database configuration."""
    
    model_config = SettingsConfigDict(env_prefix="DATABASE_")
    
    url: str = Field(
        default="postgresql+asyncpg://postgres:postgres@localhost:5432/market_firehose",
        description="Database connection URL"
    )
    pool_size: int = Field(default=20, description="Connection pool size")
    max_overflow: int = Field(default=10, description="Max overflow connections")
    echo: bool = Field(default=False, description="Echo SQL queries")


class RedisSettings(BaseSettings):
    """Redis configuration."""
    
    model_config = SettingsConfigDict(env_prefix="REDIS_")
    
    url: str = Field(
        default="redis://localhost:6379/0",
        description="Redis connection URL"
    )
    queue_db: int = Field(default=1, description="Redis DB for queue")
    pubsub_db: int = Field(default=2, description="Redis DB for pub/sub")
    max_connections: int = Field(default=50, description="Max Redis connections")


class OpenAISettings(BaseSettings):
    """OpenAI / LLM configuration."""
    
    model_config = SettingsConfigDict(env_prefix="OPENAI_")
    
    api_key: str = Field(default="", description="OpenAI API key")
    model: str = Field(default="gpt-4o-mini", description="Model to use")
    max_tokens: int = Field(default=2000, description="Max tokens per request")
    temperature: float = Field(default=0.1, description="Temperature for generation")
    request_timeout: int = Field(default=30, description="Request timeout in seconds")


class ProcessingSettings(BaseSettings):
    """Article processing configuration."""
    
    model_config = SettingsConfigDict(env_prefix="PROCESSING_")
    
    worker_concurrency: int = Field(default=10, description="Number of concurrent workers")
    batch_size: int = Field(default=20, description="Batch size for processing")
    max_retries: int = Field(default=3, description="Max retry attempts")
    timeout: int = Field(default=30, description="Processing timeout in seconds")
    queue_name: str = Field(default="article_queue", description="Redis queue name")


class APISettings(BaseSettings):
    """API configuration."""
    
    model_config = SettingsConfigDict(env_prefix="API_")
    
    host: str = Field(default="0.0.0.0", description="API host")
    port: int = Field(default=8000, description="API port")
    workers: int = Field(default=4, description="Number of workers")
    debug: bool = Field(default=False, description="Debug mode")
    api_key_header: str = Field(default="X-API-Key", description="API key header name")
    api_keys: str = Field(default="", description="Comma-separated API keys")
    
    @property
    def api_keys_list(self) -> List[str]:
        """Parse comma-separated API keys into a list."""
        if not self.api_keys:
            return []
        return [key.strip() for key in self.api_keys.split(",") if key.strip()]


class LoggingSettings(BaseSettings):
    """Logging configuration."""
    
    model_config = SettingsConfigDict(env_prefix="LOG_")
    
    level: str = Field(default="INFO", description="Log level")
    format: str = Field(default="json", description="Log format (json or text)")


class Settings(BaseSettings):
    """Main application settings."""
    
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )
    
    # Sub-configurations
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    openai: OpenAISettings = Field(default_factory=OpenAISettings)
    processing: ProcessingSettings = Field(default_factory=ProcessingSettings)
    api: APISettings = Field(default_factory=APISettings)
    logging: LoggingSettings = Field(default_factory=LoggingSettings)
    
    # Application metadata
    app_name: str = "Market Firehose System"
    app_version: str = "0.1.0"
    environment: str = Field(default="development", description="Environment name")


@lru_cache()
def get_settings() -> Settings:
    """
    Get cached application settings.
    
    Uses lru_cache to ensure settings are only loaded once.
    """
    return Settings()


# Convenience export
settings = get_settings()

