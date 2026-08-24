import os

BOT_TOKEN = os.environ.get("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")

# Enable/disable cleanup after file upload
ENABLE_CLEANUP = os.environ.get("ENABLE_CLEANUP", "1") == "1"

# Enable/disable Flask API website
ENABLE_API = os.environ.get("ENABLE_API", "1") == "1"

# Admin ID (Telegram user ID allowed to use /admin)
ADMIN_ID = int(os.environ.get("ADMIN_ID", "0"))

# ==========================================
# Admin panel (/admin)
# ==========================================
ADMIN_USERNAME = os.environ.get("ADMIN_USERNAME", "admin")
# pbkdf2_sha256, 200k iterations
ADMIN_PASSWORD_SALT = os.environ.get("ADMIN_PASSWORD_SALT", "")
ADMIN_PASSWORD_HASH = os.environ.get("ADMIN_PASSWORD_HASH", "")
# Flask session signing secret (generate: python -c "import secrets; print(secrets.token_hex(32))")
ADMIN_SECRET_KEY = os.environ.get("ADMIN_SECRET_KEY", "")
