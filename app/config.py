"""Application settings loaded from environment variables (or a .env file)."""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    backend: Literal["gcp", "local"] = "local"
    project_id: str = ""
    region: str = "europe-west1"
    bucket: str = ""
    cluster_name: str = "sparkpulse-main"
    code_prefix: str = "code"
    app_access_token: str = ""
    local_data_dir: str = "./local_data"
    local_max_concurrent_jobs: int = 1
    max_upload_mb: int = 2048
    signed_url_minutes: int = 30
    poll_interval_s: int = 5

    @property
    def max_upload_bytes(self) -> int:
        return self.max_upload_mb * 1024 * 1024


@lru_cache
def get_settings() -> Settings:
    return Settings()
