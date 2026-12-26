"""Environment-aware database configuration for pipeline scripts."""

import os
from urllib.parse import quote_plus


def get_database_url() -> str:
    app_env = os.getenv("APP_ENV", "dev").strip().lower()
    if app_env in {"dev", "development"}:
        database_url = os.getenv("DATABASE_URL_DEV") or os.getenv("DATABASE_URL_TEST")
        if not database_url:
            raise RuntimeError("APP_ENV=dev requires DATABASE_URL_DEV (or DATABASE_URL_TEST); production DATABASE_URL is never used in dev mode.")
        return database_url
    if app_env == "test":
        database_url = os.getenv("DATABASE_URL_TEST")
        if not database_url:
            raise RuntimeError("APP_ENV=test requires DATABASE_URL_TEST.")
        return database_url
    if app_env != "prod":
        raise RuntimeError("APP_ENV must be dev, test, or prod.")

    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return database_url

    host = os.getenv("SUPABASE_DB_HOST")
    password = os.getenv("SUPABASE_DB_PASSWORD")
    if not host or not password:
        raise RuntimeError("APP_ENV=prod requires DATABASE_URL or SUPABASE_DB_HOST and SUPABASE_DB_PASSWORD.")
    return (
        f"postgresql+psycopg2://{quote_plus(os.getenv('SUPABASE_DB_USER', 'postgres'))}"
        f":{quote_plus(password)}@{host}:{os.getenv('SUPABASE_DB_PORT', '5432')}"
        f"/{os.getenv('SUPABASE_DB_NAME', 'postgres')}?sslmode={os.getenv('SUPABASE_DB_SSLMODE', 'require')}"
    )


def require_destructive_confirmation() -> None:
    """Require explicit authorization for destructive SQL in production."""
    if os.getenv("APP_ENV", "dev").strip().lower() == "prod" and os.getenv("ALLOW_PROD_DESTRUCTIVE_SQL") != "YES":
        raise RuntimeError("Destructive SQL is blocked in production without ALLOW_PROD_DESTRUCTIVE_SQL=YES.")
