import os

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://fs:fs@localhost:5432/fs")
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
KEY_PREFIX = os.environ.get("FS_KEY_PREFIX", "fs")
