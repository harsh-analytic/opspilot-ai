from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def _normalize_postgres_query(url: str, *, for_asyncpg: bool) -> str:
    parts = urlsplit(url)
    params = parse_qsl(parts.query, keep_blank_values=True)
    cleaned: list[tuple[str, str]] = []
    has_ssl = False
    for key, val in params:
        lk = key.lower()
        if lk == "channel_binding":
            continue
        if for_asyncpg and lk == "sslmode":
            if val.lower() in {"require", "verify-full", "verify-ca", "prefer"}:
                cleaned.append(("ssl", "require"))
                has_ssl = True
            elif val.lower() == "disable":
                cleaned.append(("ssl", "disable"))
                has_ssl = True
            continue
        if not for_asyncpg and lk == "ssl":
            cleaned.append(("sslmode", val))
            has_ssl = True
            continue
        if lk in {"ssl", "sslmode"}:
            has_ssl = True
        cleaned.append((key, val))
    if not has_ssl and "neon.tech" in (parts.hostname or ""):
        cleaned.append(("ssl" if for_asyncpg else "sslmode", "require"))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(cleaned), parts.fragment))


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
        url = value.strip()
        if url.startswith("postgres://"):
            url = "postgresql+asyncpg://" + url[len("postgres://") :]
        elif url.startswith("postgresql://"):
            url = "postgresql+asyncpg://" + url[len("postgresql://") :]
        if url.startswith("postgresql+asyncpg://"):
            return _normalize_postgres_query(url, for_asyncpg=True)
        return url

    @property
    def is_postgres(self) -> bool:
        return self.database_url.startswith("postgresql+asyncpg://")

    @property
    def psycopg_database_url(self) -> str:
        url = self.database_url
        if url.startswith("postgresql+asyncpg://"):
            url = "postgresql://" + url[len("postgresql+asyncpg://") :]
            return _normalize_postgres_query(url, for_asyncpg=False)
        return url

    @property
    def cors_origin_list(self) -> list[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    @property
    def active_llm_provider(self) -> str:
        return self.llm_provider.strip().lower()


settings = Settings()
