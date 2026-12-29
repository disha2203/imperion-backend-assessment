from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    DATABASE_URL: str = (
        "postgresql+asyncpg://imperion_app:imperion_app_secret@postgres:5432/imperion_leads"
    )
    MIGRATION_DATABASE_URL: str = (
        "postgresql+asyncpg://imperion:imperion_secret@postgres:5432/imperion_leads"
    )
    APP_DB_USER: str = "imperion_app"
    APP_DB_PASSWORD: str = "imperion_app_secret"

    REDIS_URL: str = "redis://redis:6379/0"
    CELERY_BROKER_URL: str | None = None
    CELERY_RESULT_BACKEND: str | None = None

    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"

    OPENAI_API_KEY: str | None = None
    OPENAI_MODEL: str = "gpt-4o-mini"
    OPENAI_API_BASE_URL: str = "https://api.openai.com/v1"

    LLM_TIMEOUT_SECONDS: float = 10.0
    LLM_MAX_TRANSIENT_RETRIES: int = 3
    LLM_MAX_CORRECTION_RETRIES: int = 2
    LLM_BACKOFF_BASE_SECONDS: float = 0.5
    LLM_BACKOFF_MAX_SECONDS: float = 4.0
    LLM_BACKOFF_JITTER_SECONDS: float = 0.3

    CRM_TIMEOUT_SECONDS: float = 5.0
    CRM_MAX_RETRIES: int = 5
    CRM_BACKOFF_BASE_SECONDS: float = 0.5
    CRM_BACKOFF_MAX_SECONDS: float = 5.0
    CRM_BACKOFF_JITTER_SECONDS: float = 0.3

    RECONCILE_INTERVAL_SECONDS: float = 10.0
    RECONCILE_SLA_SECONDS: float = 15.0
    RECONCILE_BATCH_SIZE: int = 100

    LOG_LEVEL: str = "INFO"
    API_BASE_URL: str = "http://127.0.0.1:8000"
    DLQ_REDIS_KEY: str = "imperion:dlq"

    @property
    def broker_url(self) -> str:
        return self.CELERY_BROKER_URL or self.REDIS_URL

    @property
    def result_backend(self) -> str:
        return self.CELERY_RESULT_BACKEND or self.REDIS_URL


settings = Settings()
