from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    database_url: str = "sqlite+aiosqlite:///./opspilot.db"
    database_echo: bool = False
    cors_origins: str = (
        "http://localhost:3001,http://127.0.0.1:3001,"
        "http://localhost:5174,http://127.0.0.1:5174"
    )
    webhook_secret: str = ""
    llm_provider: str = "groq"  # groq | mock
    groq_api_key: str | None = None
    groq_model: str = "openai/gpt-oss-120b"
    groq_base_url: str = "https://api.groq.com/openai/v1"
    llm_timeout_seconds: int = 45
    llm_max_tokens: int = 700
    worker_enabled: bool = True
    worker_poll_interval_seconds: float = 0.4
    worker_max_attempts: int = 3

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
    )

    @field_validator("database_url")
    @classmethod
    def normalize_async_database_url(cls, value: str) -> str:
        if value.startswith("postgres://"):
            return "postgresql+asyncpg://" + value[len("postgres://") :]
        if value.startswith("postgresql://"):
            return "postgresql+asyncpg://" + value[len("postgresql://") :]
        return value

    @property
    def is_postgres(self) -> bool:
        return self.database_url.startswith("postgresql+asyncpg://")

    @property
    def psycopg_database_url(self) -> str:
        if self.database_url.startswith("postgresql+asyncpg://"):
            return "postgresql://" + self.database_url[len("postgresql+asyncpg://") :]
        return self.database_url

    @property
    def cors_origin_list(self) -> list[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    @property
    def active_llm_provider(self) -> str:
        return self.llm_provider.strip().lower()


settings = Settings()
