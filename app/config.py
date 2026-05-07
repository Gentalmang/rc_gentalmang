from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str = "postgresql://notify:notify@localhost:5432/notify"
    redis_url: str = "redis://localhost:6379/0"

    # Retry config
    max_attempts: int = 10
    base_retry_delay: float = 1.0   # seconds
    max_retry_delay: float = 86400  # 24h cap

    class Config:
        env_file = ".env"


settings = Settings()
