from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration, read from environment variables (or a local .env)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "StockSense"
    database_url: str = "postgresql://stocksense:stocksense_pass@localhost:5432/stocksense"

    # Per-worker pool. 2 Uvicorn workers x 25 = 50 connections (< Postgres default 100).
    db_pool_min: int = 5
    db_pool_max: int = 25
    db_pool_timeout: float = 30.0

    # Set to true when connecting through PgBouncer in transaction mode
    # (e.g. Supabase pooler on port 6543) - disables server-side prepared statements.
    db_disable_prepare: bool = False


settings = Settings()
