"""
Django settings for pytest: import production settings, then force SQLite.

Use: DJANGO_SETTINGS_MODULE=config.settings_test (see pyproject.toml).
"""
import os

os.environ.setdefault("SECRET_KEY", "pytest-secret-not-for-production")
os.environ.setdefault("POSTGRES_USER", "pytest")
os.environ.setdefault("POSTGRES_PASSWORD", "pytest")
os.environ.setdefault("POSTGRES_HOST", "localhost")
os.environ.setdefault("POSTGRES_PORT", "5432")
os.environ.setdefault("POSTGRES_DB", "pytest")
os.environ.setdefault("DEBUG", "True")

from .settings import *  # noqa: E402,F401,F403

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": ":memory:",
    }
}
