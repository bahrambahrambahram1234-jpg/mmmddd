# GitHub repository URL preserved per configuration: https://github.com/bahrambahrambahram1234-jpg/mmmddd/tree/main
import asyncio
import sys
if __name__ == '__main__':
    sys.modules['main'] = sys.modules[__name__]  # share state with both transport modules
import ip_slots
import json
import os
import html
import hashlib
import secrets
import uuidn
import time
import re
import base64
import sqlite3
import socket
from datetime import datetime, timezone, timedelta
from urllib.parse import quote
from collections import deque, defaultdict

from fastapi import FastAPI, Request, HTTPException, WebSocket, WebSocketDisconnect, Depends
from fastapi.responses import Response, HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
import uvicorn
import httpx
import logging
import psutil

try:
    import telebot
    from telebot.async_telebot import AsyncTeleBot
    from telebot import types
    TELEBOT_AVAILABLE = True
except ImportError:
    TELEBOT_AVAILABLE = False
    print("WARNING: Please install pyTelegramBotAPI to enable the Telegram Bot: pip install pyTelegramBotAPI")

log_queue = deque(maxlen=150)

class QueueHandler(logging.Handler):
    def emit(self, record):
        try:
            msg = self.format(record)
            log_queue.append(msg)
        except Exception:
            pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("エムエムディー-Gateway")

q_handler = QueueHandler()
q_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
logger.addHandler(q_handler)
logging.getLogger("uvicorn.error").addHandler(q_handler)
logging.getLogger("uvicorn.access").addHandler(q_handler)

app = FastAPI(title="エムエムディー Panel", docs_url=None, redoc_url=None)

# Bump this on every release so the dashboard can notify already-open sessions
# that a new version is available / was just applied.
PANEL_VERSION = "1.1.0"

# GitHub repo checked for update notifications
GITHUB_REPO = "bahrambahrambahram1234-jpg/mmmddd"

async def check_github_latest(force: bool = False) -> dict:
    """Fetches the latest release tag from GitHub, caches in SQLite.
    Only actually calls the API if force=True or no cached data exists."""
    conn = get_db()
    try:
        cur = conn.execute("SELECT latest_tag, latest_url, checked_at FROM github_cache WHERE id = 1")
        row = cur.fetchone()
    finally:
        conn.close()

    now = time.time()
    cached_tag = row["latest_tag"] if row else None
    cached_url = row["latest_url"] if row else None
    cached_at = row["checked_at"] if row else 0

    if not force and cached_tag and (now - cached_at) < 60:
        return {"tag": cached_tag, "url": cached_url, "checked_at": cached_at}

    global http_client
    if http_client is None:
        return {"tag": cached_tag, "url": cached_url, "checked_at": cached_at}

    new_tag = cached_tag
    new_url = cached_url
    try:
        r = await http_client.get(
            f"https://api.github.com/repos/{GITHUB_REPO}/releases/latest",
            headers={"Accept": "application/vnd.github+json"},
        )
        if r.status_code == 200:
            data = r.json()
            new_tag = data.get("tag_name") or data.get("name")
            new_url = data.get("html_url")
        else:
            r2 = await http_client.get(f"https://api.github.com/repos/{GITHUB_REPO}/commits/main")
            if r2.status_code == 200:
                data2 = r2.json()
                sha = data2.get("sha") or ""
                new_tag = sha[:7] if sha else cached_tag
                new_url = f"https://github.com/{GITHUB_REPO}/commit/{sha}" if sha else cached_url
    except Exception as e:
        logger.warning(f"GitHub version check failed: {e}")

    conn = get_db()
    try:
        conn.execute("INSERT OR REPLACE INTO github_cache (id, latest_tag, latest_url, checked_at) VALUES (1, ?, ?, ?)",
                     (new_tag, new_url, now))
        conn.commit()
    finally:
        conn.close()

    # Create notification if a new version is detected
    if new_tag and new_tag != cached_tag and cached_tag:
        await create_notification(
            type="update",
            title=f"New version: {new_tag}",
            message=f"Panel version {cached_tag} → {new_tag} is available on GitHub.",
            link=new_url,
        )

    return {"tag": new_tag, "url": new_url, "checked_at": now}

async def usage_cache_updater_loop():
    """هر ۱۵ ثانیه، مصرف همه کاربرا رو از نودها می‌گیره و cache رو آپدیت می‌کنه."""
    await asyncio.sleep(15)  # تأخیر اولیه
    while True:
        try:
            uids = list(LINKS.keys())
            # برای هر کاربر، به‌صورت موازی از همه نودها بپرس
            for uid in uids[:100]:  # حداکثر ۱۰۰ کاربر
                try:
                    from nodes import fetch_all_nodes_usage
                    node_total = await asyncio.wait_for(
                        fetch_all_nodes_usage(uid),
                        timeout=15.0
                    )
                    _node_usage_cache[uid] = (node_total, time.time())
                    logger.debug(f"[USAGE-CACHE] Updated cache for {uid[:8]}: {node_total} bytes")
                except asyncio.TimeoutError:
                    logger.warning(f"[USAGE-CACHE] Timeout for {uid[:8]}")
                except Exception as e:
                    logger.debug(f"[USAGE-CACHE] Failed for {uid[:8]}: {e}")
        except Exception as e:
            logger.error(f"[USAGE-CACHE] Loop error: {e}")
        await asyncio.sleep(15)  # هر ۱۵ ثانیه

async def github_check_loop():
    """Background task: check GitHub every 60 seconds for new releases."""
    await asyncio.sleep(10)  # initial delay
    while True:
        try:
            await check_github_latest(force=True)
        except Exception as e:
            logger.warning(f"GitHub periodic check error: {e}")
        await asyncio.sleep(60)


# ── Notifications ────────────────────────────────────────────────────────

async def create_notification(type: str, title: str, message: str, link: str | None = None):
    conn = get_db()
    try:
        conn.execute(
            "INSERT INTO notifications (type, title, message, link, created_at) VALUES (?, ?, ?, ?, ?)",
            (type, title, message, link, datetime.now(timezone.utc).isoformat()),
        )
        conn.commit()
    except Exception as e:
        logger.error(f"Error creating notification: {e}")
    finally:
        conn.close()

async def get_unread_notification_count() -> int:
    conn = get_db()
    try:
        cur = conn.execute("SELECT COUNT(*) as cnt FROM notifications WHERE seen = 0")
        row = cur.fetchone()
        return row["cnt"] if row else 0
    finally:
        conn.close()

async def get_notifications(limit: int = 50) -> list:
    conn = get_db()
    try:
        cur = conn.execute(
            "SELECT id, type, title, message, link, seen, created_at FROM notifications ORDER BY created_at DESC LIMIT ?",
            (limit,),
        )
        return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()

def _get_or_create_secret() -> str:
    """Returns a stable secret key across restarts.

    Previously this fell back to secrets.token_urlsafe(32) on every process
    start when SECRET_KEY wasn't set, which changed the key each restart.
    Since password hashes are salted with this secret, that made the stored
    admin password hash (and every changed password) unverifiable after any
    restart, effectively locking everyone out. We now persist a generated
    secret to a local file so it stays constant across restarts.
    """
    env_secret = os.environ.get("SECRET_KEY")
    if env_secret:
        return env_secret
    secret_file = "/data/secret.key" if os.path.isdir("/data") else "secret.key"
    try:
        if os.path.exists(secret_file):
            with open(secret_file, "r", encoding="utf-8") as f:
                existing = f.read().strip()
                if existing:
                    return existing
    except Exception:
        pass
    new_secret = secrets.token_urlsafe(32)
    try:
        with open(secret_file, "w", encoding="utf-8") as f:
            f.write(new_secret)
    except Exception as e:
        logger.warning(f"Could not persist secret.key, sessions/passwords will reset on restart: {e}")
    return new_secret

CONFIG = {
    "port": int(os.environ.get("PORT", 8000)),
    "secret": _get_or_create_secret(),
    "telegram_token": "",
    "telegram_admin_id": "",
    "bot_lang": "en",
    "railway_token": "",
    "notify_connections": "0",
}

app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])
app.mount("/client", StaticFiles(directory="client"), name="client")

connections: dict = {}
connections_lock = asyncio.Lock()
connection_sockets: dict = {}
link_ip_map: dict = defaultdict(set)
stats = {"total_bytes": 0, "total_requests": 0, "total_errors": 0, "start_time": time.time()}
error_logs: deque = deque(maxlen=50)
hourly_traffic: dict = defaultdict(int)
daily_traffic: dict = defaultdict(int)
http_client: httpx.AsyncClient | None = None

LINKS: dict = {}
LINKS_LOCK = asyncio.Lock()
CUSTOM_ADDRESSES: list = []
CUSTOM_ADDRESSES_LOCK = asyncio.Lock()

notified_uids = set()

SESSION_COOKIE = "ren_session"
SESSION_TTL = 60 * 60 * 24 * 7
PANEL_IDLE_SECONDS = 15 * 60
UNLIMITED_QUOTA_BYTES = 53687091200000
# پورت همیشه ثابت روی 443 است — دیگه قابل تغییر توسط کاربر نیست
DEFAULT_PORT = 443
MIN_PORT, MAX_PORT = 1, 65535

# نوع پروتکل (auth scheme) و ترابرد به‌صورت دو بُعد جدا از هم هستن؛ کاربر برای هر
# کانفیگ هرکدوم رو مستقل از اون یکی انتخاب می‌کنه (مثلاً Trojan + XHTTP stream-up
# یا VLESS + WebSocket و ...). مقدار ذخیره‌شده‌ی نهایی همیشه "{auth}-{transport}"ه.
AUTH_TYPES = ("vless", "trojan")
DEFAULT_AUTH = "vless"

TRANSPORTS = ("ws", "xhttp-packet-up", "xhttp-stream-up")
DEFAULT_TRANSPORT = "ws"

PROTOCOLS = tuple(f"{a}-{t}" for a in AUTH_TYPES for t in TRANSPORTS)
DEFAULT_PROTOCOL = f"{DEFAULT_AUTH}-{DEFAULT_TRANSPORT}"

def split_protocol(protocol: str) -> tuple[str, str]:
    """مقدار ذخیره‌شده‌ی protocol ("auth-transport") رو به دو بخش auth/transport می‌شکونه."""
    protocol = normalize_protocol(protocol)
    auth, transport = protocol.split("-", 1)
    return auth, transport

def normalize_protocol(value: str | None) -> str:
    """قدیم‌ترها مقدار protocol فقط ترابرد بود (مثلاً 'xhttp-packet-up' بدون
    پیشوند auth) چون auth همیشه vless بود. این تابع مقادیر قدیمی رو به فرمت
    جدید 'auth-transport' تبدیل می‌کنه تا کانفیگ‌های قبلی خراب نشن."""
    value = (value or "").strip().lower()
    if value in PROTOCOLS:
        return value
    if value in TRANSPORTS:  # legacy value با auth ضمنی vless
        return f"vless-{value}"
    return DEFAULT_PROTOCOL

# Fingerprint (uTLS) های قابل انتخاب برای هر کانفیگ — مستقل برای هر پروتکل انتخاب می‌شه
FINGERPRINTS = ("chrome", "firefox", "safari", "ios", "android", "edge", "360", "qq", "random", "randomized")
DEFAULT_FINGERPRINT = "chrome"

# لیست بسته‌ی ALPNهای قابل‌انتخاب (دیگه فیلد آزاد نیست) — مستقل برای هر پروتکل انتخاب می‌شه
ALPN_OPTIONS = ("h3", "h2", "http/1.1", "h3,h2,http/1.1", "h3,h2", "h2,http/1.1")

# پیش‌فرض ALPN بر اساس نوع ترابرد، وقتی کاربر مقدار انتخاب نکرده (auth روی این تاثیری نداره)
DEFAULT_ALPN_BY_PROTOCOL = {}
for _auth in AUTH_TYPES:
    DEFAULT_ALPN_BY_PROTOCOL[f"{_auth}-ws"] = "http/1.1"
    DEFAULT_ALPN_BY_PROTOCOL[f"{_auth}-xhttp-packet-up"] = "h2,http/1.1"
    DEFAULT_ALPN_BY_PROTOCOL[f"{_auth}-xhttp-stream-up"] = "h2,http/1.1"
del _auth

# ═══════════════════ ساختار «variants» — هر لینک می‌تونه هم‌زمان هم VLESS هم Trojan ═══════════════════
# هر لینک به‌جای یک protocol واحد، یک variant مستقل برای هر auth type داره:
#   link["variants"] = {
#       "vless":  {"enabled": bool, "transport": ..., "fingerprint": ..., "alpn": ...},
#       "trojan": {"enabled": bool, "transport": ..., "fingerprint": ..., "alpn": ...},
#   }
# حداقل یکی از دو تا باید enabled باشه.

def default_variants() -> dict:
    return {
        "vless": {"enabled": True, "transport": DEFAULT_TRANSPORT, "fingerprint": DEFAULT_FINGERPRINT, "alpn": DEFAULT_ALPN_BY_PROTOCOL["vless-ws"]},
        "trojan": {"enabled": False, "transport": DEFAULT_TRANSPORT, "fingerprint": DEFAULT_FINGERPRINT, "alpn": DEFAULT_ALPN_BY_PROTOCOL["trojan-ws"]},
    }

def sanitize_variant(v: dict | None, auth: str) -> dict:
    v = v or {}
    transport = str(v.get("transport") or DEFAULT_TRANSPORT).strip().lower()
    if transport not in TRANSPORTS:
        transport = DEFAULT_TRANSPORT
    fp = str(v.get("fingerprint") or DEFAULT_FINGERPRINT).strip().lower()
    if fp not in FINGERPRINTS:
        fp = DEFAULT_FINGERPRINT
    alpn = str(v.get("alpn") or "").strip()
    if alpn not in ALPN_OPTIONS:
        alpn = DEFAULT_ALPN_BY_PROTOCOL.get(f"{auth}-{transport}", "http/1.1")
    return {"enabled": bool(v.get("enabled", False)), "transport": transport, "fingerprint": fp, "alpn": alpn}

def sanitize_variants(variants: dict | None) -> dict:
    variants = variants or {}
    result = {auth: sanitize_variant(variants.get(auth), auth) for auth in AUTH_TYPES}
    if not any(result[a]["enabled"] for a in AUTH_TYPES):
        result["vless"]["enabled"] = True  # حداقل یکی باید فعال بمونه
    return result

def variants_from_legacy(protocol: str, fingerprint: str, alpn: str) -> dict:
    """کانفیگ‌های قدیمی که فقط یک protocol/fingerprint/alpn ستونی داشتن رو به فرمت جدید تبدیل می‌کنه."""
    auth, transport = split_protocol(protocol)
    variants = default_variants()
    for a in AUTH_TYPES:
        variants[a]["enabled"] = False
    variants[auth] = {
        "enabled": True, "transport": transport,
        "fingerprint": fingerprint or DEFAULT_FINGERPRINT,
        "alpn": alpn or DEFAULT_ALPN_BY_PROTOCOL.get(f"{auth}-{transport}", "http/1.1"),
    }
    return variants

def variants_to_legacy(variants: dict) -> tuple[str, str, str]:
    """برای پرشدن ستون‌های قدیمی protocol/fingerprint/alpn (صرفاً برای سازگاری با ابزارهای بیرونی)."""
    for auth in AUTH_TYPES:
        v = (variants or {}).get(auth, {})
        if v.get("enabled"):
            return f"{auth}-{v.get('transport', DEFAULT_TRANSPORT)}", v.get("fingerprint", DEFAULT_FINGERPRINT), v.get("alpn", "")
    return DEFAULT_PROTOCOL, DEFAULT_FINGERPRINT, ""

def variants_from_body(body: dict, base: dict | None = None) -> dict:
    """بدنه‌ی JSON درخواست (فیلدهای vless_enabled/vless_transport/... و trojan_*) رو
    به ساختار variants تبدیل می‌کنه. base مقادیر پیش‌فرض/موجود رو برای فیلدهایی که
    توی body نیومدن فراهم می‌کنه (برای PATCH جزئی)."""
    base = base or default_variants()
    result = {}
    for auth in AUTH_TYPES:
        cur = dict(base.get(auth, {}))
        if f"{auth}_enabled" in body:
            cur["enabled"] = bool(body.get(f"{auth}_enabled"))
        if f"{auth}_transport" in body:
            cur["transport"] = body.get(f"{auth}_transport")
        if f"{auth}_fingerprint" in body:
            cur["fingerprint"] = body.get(f"{auth}_fingerprint")
        if f"{auth}_alpn" in body:
            cur["alpn"] = body.get(f"{auth}_alpn")
        result[auth] = cur
    return sanitize_variants(result)

    # ═══════════════════════════════════════════════════════════════════════
# 🌐 NODE SYSTEM — لیست کشورها + توابع پایه
# ═══════════════════════════════════════════════════════════════════════

COUNTRIES = {
    "nl": {"name": "Netherlands",   "flag": "🇳🇱"},
    "us": {"name": "United States", "flag": "🇺🇸"},
    "sg": {"name": "Singapore",     "flag": "🇸🇬"},
    "fi": {"name": "Finland",       "flag": "🇫🇮"},
    "de": {"name": "Germany",       "flag": "🇩🇪"},
    "jp": {"name": "Japan",         "flag": "🇯🇵"},
    "gb": {"name": "United Kingdom","flag": "🇬🇧"},
    "fr": {"name": "France",        "flag": "🇫🇷"},
    "tr": {"name": "Turkey",        "flag": "🇹🇷"},
    "ae": {"name": "UAE",           "flag": "🇦🇪"},
    "ca": {"name": "Canada",        "flag": "🇨🇦"},
    "au": {"name": "Australia",     "flag": "🇦🇺"},
    "it": {"name": "Italy",         "flag": "🇮🇹"},
    "es": {"name": "Spain",         "flag": "🇪🇸"},
    "se": {"name": "Sweden",        "flag": "🇸🇪"},
    "ch": {"name": "Switzerland",   "flag": "🇨🇭"},
    "at": {"name": "Austria",       "flag": "🇦🇹"},
    "pl": {"name": "Poland",        "flag": "🇵🇱"},
    "ru": {"name": "Russia",        "flag": "🇷🇺"},
    "in": {"name": "India",         "flag": "🇮🇳"},
    "kr": {"name": "South Korea",   "flag": "🇰🇷"},
    "hk": {"name": "Hong Kong",     "flag": "🇭🇰"},
    "ir": {"name": "Iran",          "flag": "🇮🇷"},
    "br": {"name": "Brazil",        "flag": "🇧🇷"},
    "be": {"name": "Belgium",       "flag": "🇧🇪"},
}

MAX_NODES = 17

NODE_SETTINGS_KEYS = (
    "panel_role",
    "panel_name",
    "panel_country",
    "panel_flag",
    "my_api_token",
    "master_url",
    "master_token",
)


def generate_node_token() -> str:
    """توکن امن برای احراز هویت بین مستر و نودها تولید می‌کنه."""
    return "nd_" + secrets.token_urlsafe(32)


def get_panel_role() -> str:
    """نقش این پنل رو برمی‌گردونه: 'master' یا 'slave'."""
    return CONFIG.get("panel_role", "master")


def get_panel_flag() -> str:
    """پرچم این پنل رو برمی‌گردونه."""
    return CONFIG.get("panel_flag", "🇳🇱")


def get_panel_name() -> str:
    """نام این پنل رو برمی‌گردونه."""
    return CONFIG.get("panel_name", "Master")


def init_node_settings():
    """اگه تنظیمات نود وجود نداشته باشه، مقدار پیش‌فرض می‌ذاره."""
    conn = get_db()
    try:
        existing = set()
        cur = conn.execute("SELECT key FROM settings")
        for row in cur.fetchall():
            existing.add(row["key"])
        
        defaults = {
            "panel_role": "master",
            "panel_name": "Master-Panel",
            "panel_country": "nl",
            "panel_flag": "🇳🇱",
            "my_api_token": generate_node_token(),
            "master_url": "",
            "master_token": "",
        }
        
        for key, val in defaults.items():
            if key not in existing:
                conn.execute(
                    "INSERT INTO settings (key, value) VALUES (?, ?)",
                    (key, val)
                )
                CONFIG[key] = val
                logger.info(f"[NODE] Initialized setting '{key}'")
        
        conn.commit()
    finally:
        conn.close()

DB_FILE = "/data/panel.db" if os.path.isdir("/data") else "panel.db"
if os.path.isdir("/data"):
    logger.warning(f"[STARTUP] Persistent volume detected at /data -> using {DB_FILE} (data survives restarts/deploys)")
else:
    logger.warning(f"[STARTUP] NO persistent volume found at /data -> using EPHEMERAL {DB_FILE} (ALL links/data will be LOST on next restart/deploy!)")
DB_LOCK = asyncio.Lock()
bot = None
bot_polling_task: asyncio.Task | None = None

BOT_I18N = {
    "en": {
        "btn_stats": "📊 Stats",
        "btn_users": "👥 Users",
        "btn_top": "🔝 Top Users",
        "btn_create": "➕ Create User",
        "btn_addip": "🌐 Add Clean IP",
        "btn_lang": "فارسی",
        "welcome": "👑 <b>Welcome to エムエムディー Panel!</b>\nManage your VLESS inbounds.",
        "lang_switched": "🌐 Language switched to <b>English</b>.",
        "stats": (
            "<b>📊 Server Status Dashboard</b>\n\n"
            "🌐 <b>Domain:</b> <code>{domain}</code>\n"
            "🔋 <b>CPU:</b> <code>{cpu}</code>\n"
            "💾 <b>Memory:</b> <code>{mem}</code>\n"
            "⏱ <b>Uptime:</b> <code>{uptime}</code>\n"
            "👥 <b>Active Connections:</b> <code>{active}</code>\n"
            "📈 <b>Total Traffic:</b> <code>{traffic} MB</code>\n"
            "🔑 <b>Total Inbounds:</b> <code>{links}</code>"
        ),
        "users_title": "<b>👥 Users List & Usage:</b>\n",
        "users_line": "• <b>{label}</b>: {used} / {limit} (⌛ {exp}) | {status}",
        "no_inbounds": "No inbounds found.",
        "status_on": "🟢 On",
        "status_off": "🔴 Off",
        "top_title": "<b>🔝 Top 5 Users by Usage:</b>\n",
        "top_line": "{i}. <b>{label}</b>: Used {used} of {limit}",
        "create_format": (
            "❌ <b>Invalid format.</b>\n"
            "Format: <code>/create [name] [limit_GB] [days]</code>\n"
            "Example: <code>/create Ali 15 30</code>"
        ),
        "create_bad_name": "❌ <b>Name must contain only English letters and numbers.</b>",
        "create_bad_limit": "❌ <b>Traffic limit must be a number.</b>",
        "create_bad_days": "❌ <b>Days valid must be an integer.</b>",
        "create_exists": "❌ <b>An inbound with the name '{label}' already exists.</b>",
        "create_success": (
            "✅ <b>Inbound Created Successfully!</b>\n\n"
            "👤 <b>Name:</b> <code>{label}</code>\n"
            "📊 <b>Quota:</b> <code>{quota}</code>\n"
            "⌛ <b>Expiry:</b> <code>{expiry}</code>\n\n"
            "🔗 <b>VLESS Link:</b>\n<code>{vless}</code>\n\n"
            "🌐 <b>Subscription URL:</b>\n<code>{sub}</code>"
        ),
        "unlimited": "Unlimited",
        "days_fmt": "{days} days",
        "addaddr_format": "❌ Format: <code>/addaddr [ip_or_domain]</code>",
        "addaddr_invalid": "❌ Invalid address format.",
        "addaddr_exists": "⚠️ Address '{addr}' is already in the list.",
        "addaddr_success": "✅ Clean IP/Domain <code>{addr}</code> successfully added.",
        "toggle_format": "❌ Format: <code>/{action} [username]</code>",
        "not_found": "❌ User '{name}' not found.",
        "toggle_success": "✅ User <code>{name}</code> successfully <b>{state}</b>.",
        "state_enabled": "Enabled",
        "state_disabled": "Disabled",
        "reset_format": "❌ Format: <code>/reset [username]</code>",
        "reset_success": "🔄 Usage reset to 0 for user <code>{name}</code>.",
        "create_guide": (
            "➕ <b>How to create a user:</b>\n\n"
            "Use the <code>/create</code> command. Format:\n"
            "<code>/create [name] [limit_GB] [days]</code>\n\n"
            "<b>Examples:</b>\n"
            "• <code>/create Ali 15 30</code> (15GB limit, 30 days validity)\n"
            "• <code>/create Reza 0 0</code> (Unlimited, No Expiry)"
        ),
        "addip_guide": (
            "🌐 <b>How to add Clean IP:</b>\n\n"
            "Use the <code>/addaddr</code> command. Format:\n"
            "<code>/addaddr [ip_or_domain]</code>\n\n"
            "<b>Example:</b>\n"
            "• <code>/addaddr cf.example.com</code>\n"
            "• <code>/addaddr 1.1.1.1</code>"
        ),
        "quota_alert": (
            "⚠️ <b>Quota Alert!</b>\n"
            "User: <code>{label}</code> has reached their limit.\n"
            "Usage: <code>{used} / {limit}</code>"
        ),
        "expiry_alert": (
            "⏰ <b>Expiry Alert!</b>\n"
            "User: <code>{label}</code> has expired.\n"
            "Expiry date: <code>{exp}</code>"
        ),
    },
    "fa": {
        "btn_stats": "📊 آمار",
        "btn_users": "👥 کاربران",
        "btn_top": "🔝 پرمصرف‌ترین‌ها",
        "btn_create": "➕ ساخت کاربر",
        "btn_addip": "🌐 افزودن آی‌پی تمیز",
        "btn_lang": "English",
        "welcome": "👑 <b>به پنل エムエムディー خوش اومدی!</b>\nاینباندهای VLESS رو مستقیم از تلگرام مدیریت کن.",
        "lang_switched": "🌐 زبان به <b>فارسی</b> تغییر یافت.",
        "stats": (
            "<b>📊 وضعیت سرور</b>\n\n"
            "🌐 <b>دامنه:</b> <code>{domain}</code>\n"
            "🔋 <b>پردازنده:</b> <code>{cpu}</code>\n"
            "💾 <b>رم:</b> <code>{mem}</code>\n"
            "⏱ <b>آپ‌تایم:</b> <code>{uptime}</code>\n"
            "👥 <b>اتصالات فعال:</b> <code>{active}</code>\n"
            "📈 <b>ترافیک کل:</b> <code>{traffic} MB</code>\n"
            "🔑 <b>تعداد کاربران:</b> <code>{links}</code>"
        ),
        "users_title": "<b>👥 لیست کاربران و میزان مصرف:</b>\n",
        "users_line": "• <b>{label}</b>: {used} / {limit} (⌛ {exp}) | {status}",
        "no_inbounds": "هیچ کاربری یافت نشد.",
        "status_on": "🟢 فعال",
        "status_off": "🔴 غیرفعال",
        "top_title": "<b>🔝 ۵ کاربر پرمصرف:</b>\n",
        "top_line": "{i}. <b>{label}</b>: مصرف {used} از {limit}",
        "create_format": (
            "❌ <b>فرمت اشتباه است.</b>\n"
            "فرمت: <code>/create [نام] [حجم_GB] [روز]</code>\n"
            "مثال: <code>/create Ali 15 30</code>"
        ),
        "create_bad_name": "❌ <b>نام فقط باید شامل حروف انگلیسی و عدد باشد.</b>",
        "create_bad_limit": "❌ <b>حجم ترافیک باید عدد باشد.</b>",
        "create_bad_days": "❌ <b>تعداد روز باید عدد صحیح باشد.</b>",
        "create_exists": "❌ <b>کاربری با نام «{label}» از قبل وجود دارد.</b>",
        "create_success": (
            "✅ <b>کاربر با موفقیت ساخته شد!</b>\n\n"
            "👤 <b>نام:</b> <code>{label}</code>\n"
            "📊 <b>حجم:</b> <code>{quota}</code>\n"
            "⌛ <b>انقضا:</b> <code>{expiry}</code>\n\n"
            "🔗 <b>لینک VLESS:</b>\n<code>{vless}</code>\n\n"
            "🌐 <b>آدرس اشتراک:</b>\n<code>{sub}</code>"
        ),
        "unlimited": "نامحدود",
        "days_fmt": "{days} روز",
        "addaddr_format": "❌ فرمت: <code>/addaddr [آی‌پی_یا_دامنه]</code>",
        "addaddr_invalid": "❌ فرمت آدرس نامعتبر است.",
        "addaddr_exists": "⚠️ آدرس «{addr}» قبلاً در لیست موجود است.",
        "addaddr_success": "✅ آی‌پی/دامنه‌ی <code>{addr}</code> با موفقیت اضافه شد.",
        "toggle_format": "❌ فرمت: <code>/{action} [نام‌کاربری]</code>",
        "not_found": "❌ کاربر «{name}» پیدا نشد.",
        "toggle_success": "✅ کاربر <code>{name}</code> با موفقیت <b>{state}</b> شد.",
        "state_enabled": "فعال",
        "state_disabled": "غیرفعال",
        "reset_format": "❌ فرمت: <code>/reset [نام‌کاربری]</code>",
        "reset_success": "🔄 مصرف کاربر <code>{name}</code> به صفر بازنشانی شد.",
        "create_guide": (
            "➕ <b>راهنمای ساخت کاربر:</b>\n\n"
            "از دستور <code>/create</code> استفاده کن. فرمت:\n"
            "<code>/create [نام] [حجم_GB] [روز]</code>\n\n"
            "<b>مثال‌ها:</b>\n"
            "• <code>/create Ali 15 30</code> (۱۵ گیگ، ۳۰ روز اعتبار)\n"
            "• <code>/create Reza 0 0</code> (نامحدود، بدون انقضا)"
        ),
        "addip_guide": (
            "🌐 <b>راهنمای افزودن آی‌پی تمیز:</b>\n\n"
            "از دستور <code>/addaddr</code> استفاده کن. فرمت:\n"
            "<code>/addaddr [آی‌پی_یا_دامنه]</code>\n\n"
            "<b>مثال:</b>\n"
            "• <code>/addaddr cf.example.com</code>\n"
            "• <code>/addaddr 1.1.1.1</code>"
        ),
        "quota_alert": (
            "⚠️ <b>هشدار اتمام حجم!</b>\n"
            "کاربر: <code>{label}</code> به سقف مصرف رسید.\n"
            "مصرف: <code>{used} / {limit}</code>"
        ),
        "expiry_alert": (
            "⏰ <b>هشدار انقضا!</b>\n"
            "کاربر: <code>{label}</code> منقضی شد.\n"
            "تاریخ انقضا: <code>{exp}</code>"
        ),
    },
}

def bot_lang() -> str:
    return CONFIG.get("bot_lang") if CONFIG.get("bot_lang") in ("en", "fa") else "en"

def L(key: str, **kwargs) -> str:
    lang = bot_lang()
    template = BOT_I18N.get(lang, BOT_I18N["en"]).get(key) or BOT_I18N["en"].get(key, key)
    try:
        return template.format(**kwargs)
    except Exception:
        return template

def build_main_keyboard():
    if not TELEBOT_AVAILABLE:
        return None
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton(L("btn_stats"), callback_data="tg_stats"),
        types.InlineKeyboardButton(L("btn_users"), callback_data="tg_users"),
        types.InlineKeyboardButton(L("btn_top"), callback_data="tg_top"),
        types.InlineKeyboardButton(L("btn_create"), callback_data="tg_create_guide"),
        types.InlineKeyboardButton(L("btn_addip"), callback_data="tg_add_ip_guide"),
        types.InlineKeyboardButton(L("btn_lang"), callback_data="tg_lang_toggle"),
    )
    return kb

# ── SQLite Database ──────────────────────────────────────────────────────

def get_db():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn

def init_db():
    conn = get_db()
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS links (
            uuid TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            limit_bytes INTEGER DEFAULT 0,
            used_bytes INTEGER DEFAULT 0,
            max_connections INTEGER DEFAULT 0,
            created_at TEXT NOT NULL,
            active INTEGER DEFAULT 1,
            expires_at TEXT,
            protocol TEXT DEFAULT 'vless-ws',
            fingerprint TEXT DEFAULT 'chrome',
            alpn TEXT DEFAULT '',
            port INTEGER DEFAULT 443
        );
        CREATE TABLE IF NOT EXISTS custom_addresses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            address TEXT NOT NULL UNIQUE
        );
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            expires_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS panel_login_limits (
            peer TEXT PRIMARY KEY,
            failures TEXT NOT NULL,
            blocked_until REAL NOT NULL,
            discard_at REAL NOT NULL
        );
        CREATE INDEX IF NOT EXISTS ix_panel_login_limits_expiry ON panel_login_limits(discard_at);
        CREATE TABLE IF NOT EXISTS auth (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            password_hash TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            type TEXT NOT NULL,
            title TEXT NOT NULL,
            message TEXT NOT NULL,
            link TEXT,
            seen INTEGER DEFAULT 0,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS github_cache (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            latest_tag TEXT,
            latest_url TEXT,
            checked_at REAL
        );
        CREATE TABLE IF NOT EXISTS nodes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            slot INTEGER UNIQUE CHECK(slot BETWEEN 1 AND 17),
            name TEXT NOT NULL,
            country_code TEXT NOT NULL,
            flag TEXT NOT NULL,
            address TEXT NOT NULL,
            api_token TEXT NOT NULL,
            status TEXT DEFAULT 'unknown',
            enabled INTEGER DEFAULT 1,
            last_check REAL,
            last_stats_json TEXT,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS node_usage (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uuid TEXT NOT NULL,
            node_slot INTEGER NOT NULL,
            used_bytes INTEGER DEFAULT 0,
            last_report REAL,
            UNIQUE(uuid, node_slot)
        );
    """)
    conn.commit()
    ensure_panel_idle_column(conn)
    # Migrate older DBs created before protocol/fingerprint/alpn/port existed
    existing_cols = {row["name"] for row in conn.execute("PRAGMA table_info(links)").fetchall()}
    for col, ddl in (
        ("protocol", "ALTER TABLE links ADD COLUMN protocol TEXT DEFAULT 'vless-ws'"),
        ("fingerprint", "ALTER TABLE links ADD COLUMN fingerprint TEXT DEFAULT 'chrome'"),
        ("alpn", "ALTER TABLE links ADD COLUMN alpn TEXT DEFAULT ''"),
        ("port", "ALTER TABLE links ADD COLUMN port INTEGER DEFAULT 443"),
        ("variants_json", "ALTER TABLE links ADD COLUMN variants_json TEXT DEFAULT ''"),
        ("external_config", "ALTER TABLE links ADD COLUMN external_config TEXT DEFAULT ''"),
    ):
        if col not in existing_cols:
            conn.execute(ddl)
    conn.commit()
    # Ensure default auth row
    cur = conn.execute("SELECT password_hash FROM auth WHERE id = 1")
    row = cur.fetchone()
    if row is None:
        conn.execute("INSERT INTO auth (id, password_hash) VALUES (1, ?)", (AUTH["password_hash"],))
        conn.commit()
    else:
        AUTH["password_hash"] = row["password_hash"]
    conn.close()
    migrate_json_to_sqlite()

def migrate_json_to_sqlite():
    json_file = "panel_db.json"
    if not os.path.exists(json_file):
        return
    conn = get_db()
    try:
        with open(json_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        # Migrate auth
        pw = data.get("auth_hash")
        if pw:
            conn.execute("INSERT OR REPLACE INTO auth (id, password_hash) VALUES (1, ?)", (pw,))
            AUTH["password_hash"] = pw
        # Migrate links
        links = data.get("links", {})
        for uid, link in links.items():
            variants = variants_from_legacy(link.get("protocol", DEFAULT_PROTOCOL), link.get("fingerprint", DEFAULT_FINGERPRINT), link.get("alpn", ""))
            legacy_protocol, legacy_fp, legacy_alpn = variants_to_legacy(variants)
            conn.execute("""
                INSERT OR REPLACE INTO links (uuid, label, limit_bytes, used_bytes, max_connections, created_at, active, expires_at, protocol, fingerprint, alpn, port, variants_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (uid, link.get("label", uid), link.get("limit_bytes", 0), link.get("used_bytes", 0),
                  link.get("max_connections", 0), link.get("created_at", datetime.now(timezone.utc).isoformat()),
                  1 if link.get("active", True) else 0, link.get("expires_at"),
                  legacy_protocol, legacy_fp, legacy_alpn, link.get("port", DEFAULT_PORT),
                  json.dumps(variants)))
            LINKS[uid] = dict(link)
            LINKS[uid]["variants"] = variants
        # Migrate addresses
        addresses = data.get("custom_addresses", [])
        CUSTOM_ADDRESSES.clear()
        for addr in addresses:
            conn.execute("INSERT OR IGNORE INTO custom_addresses (address) VALUES (?)", (addr,))
            CUSTOM_ADDRESSES.append(addr)
        # Migrate settings
        for key in ("telegram_token", "telegram_admin_id", "bot_lang"):
            val = data.get(key)
            if val:
                conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, str(val)))
                CONFIG[key] = val
        conn.commit()
        # Backup and remove old JSON
        os.rename(json_file, json_file + ".bak")
        logger.info(f"Migrated from {json_file} to SQLite database.")
    except Exception as e:
        logger.error(f"Migration error: {e}")
    finally:
        conn.close()

async def save_db():
    conn = get_db()
    try:
        async with DB_LOCK:
            # Save auth
            conn.execute("INSERT OR REPLACE INTO auth (id, password_hash) VALUES (1, ?)", (AUTH["password_hash"],))
            # Save links
            async with LINKS_LOCK:
                for uid, link in list(LINKS.items()):
                    variants = sanitize_variants(link.get("variants"))
                    legacy_protocol, legacy_fp, legacy_alpn = variants_to_legacy(variants)
                    conn.execute("""
                        INSERT OR REPLACE INTO links (uuid, label, limit_bytes, used_bytes, max_connections, created_at, active, expires_at, protocol, fingerprint, alpn, port, variants_json, external_config)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, (uid, link["label"], link["limit_bytes"], link["used_bytes"],
                          link.get("max_connections", 0), link["created_at"],
                          1 if link.get("active", True) else 0, link.get("expires_at"),
                          legacy_protocol, legacy_fp, legacy_alpn, link.get("port", DEFAULT_PORT),
                          json.dumps(variants), link.get("external_config", "")))
            # Save addresses
            async with CUSTOM_ADDRESSES_LOCK:
                conn.execute("DELETE FROM custom_addresses")
                for addr in CUSTOM_ADDRESSES:
                    conn.execute("INSERT INTO custom_addresses (address) VALUES (?)", (addr,))
            # Save settings
            settings_keys = (
                "telegram_token", "telegram_admin_id", "bot_lang", 
                "railway_token", "notify_connections",
                "panel_role", "panel_name", "panel_country", "panel_flag",
                "my_api_token", "master_url", "master_token",
                "panel_slot",
            )
            for key in settings_keys:
                conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, CONFIG.get(key, "")))
            conn.commit()
    except Exception as e:
        logger.error(f"Error saving DB: {e}")
    finally:
        conn.close()

def load_db():
    global CUSTOM_ADDRESSES, LINKS
    conn = get_db()
    try:
        # Load auth
        cur = conn.execute("SELECT password_hash FROM auth WHERE id = 1")
        row = cur.fetchone()
        if row:
            AUTH["password_hash"] = row["password_hash"]
        # Load links
        LINKS.clear()
        cur = conn.execute("SELECT * FROM links")
        for row in cur.fetchall():
            variants_raw = row["variants_json"] if "variants_json" in row.keys() else None
            variants = None
            if variants_raw:
                try:
                    variants = sanitize_variants(json.loads(variants_raw))
                except Exception:
                    variants = None
            if variants is None:
                variants = variants_from_legacy(row["protocol"], row["fingerprint"], row["alpn"])
            LINKS[row["uuid"]] = {
                "label": row["label"],
                "limit_bytes": row["limit_bytes"],
                "used_bytes": row["used_bytes"],
                "max_connections": row["max_connections"],
                "created_at": row["created_at"],
                "active": bool(row["active"]),
                "expires_at": row["expires_at"],
                "variants": variants,
                "port": row["port"] if row["port"] else DEFAULT_PORT,
                "external_config": row["external_config"] if "external_config" in row.keys() else "",
            }
        # Load addresses
        CUSTOM_ADDRESSES.clear()
        cur = conn.execute("SELECT address FROM custom_addresses")
        rows = cur.fetchall()
        if rows:
            CUSTOM_ADDRESSES.extend(row["address"] for row in rows)
        # پاک‌سازی یک‌بارمصرف: آدرس پیش‌فرض قدیمی رو دیگه نمی‌خوایم، حتی اگه از قبل
        # تو دیتابیس ذخیره شده باشه.
        if "www.speedtest.net" in CUSTOM_ADDRESSES:
            CUSTOM_ADDRESSES.remove("www.speedtest.net")
            conn.execute("DELETE FROM custom_addresses WHERE address = ?", ("www.speedtest.net",))
            conn.commit()
        # Load settings
        cur = conn.execute("SELECT key, value FROM settings")
        for row in cur.fetchall():
            CONFIG[row["key"]] = row["value"]
    except Exception as e:
        logger.error(f"Error loading DB: {e}")
    finally:
        conn.close()

def hash_password(pw: str) -> str:
    return hashlib.sha256(f"{pw}{CONFIG['secret']}".encode()).hexdigest()

AUTH = {"password_hash": hash_password("reza23231")}


async def create_session() -> str:
    token = secrets.token_urlsafe(32)
    conn = get_db()
    try:
        save_new_panel_session(conn, token)
        conn.commit()
    finally:
        conn.close()
    return token

def ensure_panel_idle_column(conn):
    # Do not infer activity from a pre-upgrade session's seven-day expiry.
    with conn:
        conn.execute('BEGIN IMMEDIATE')
        if not any(r['name'] == 'idle_until' for r in conn.execute('PRAGMA table_info(sessions)')):
            conn.execute('ALTER TABLE sessions ADD COLUMN idle_until REAL')


def save_new_panel_session(conn, token):
    now = time.time()
    conn.execute('INSERT INTO sessions(token,expires_at,idle_until) VALUES (?,?,?)',
                 (token, now + SESSION_TTL, now + PANEL_IDLE_SECONDS))


def panel_remaining(token: str | None, activity_age_ms: int | None = None) -> float:
    # Only an explicit foreground interaction can extend the idle deadline.
    # Polls, initial page checks and log messages are strictly read-only.
    if not token:
        return 0.0
    conn = get_db()
    try:
        if activity_age_ms is not None:
            conn.execute('BEGIN IMMEDIATE')
            now = time.time()
            deadline = now + PANEL_IDLE_SECONDS - max(0, activity_age_ms) / 1000.0
            conn.execute('UPDATE sessions SET idle_until=MAX(idle_until,?) '
                         'WHERE token=? AND expires_at>? AND idle_until>?',
                         (deadline, token, now, now))
            conn.commit()
        row = conn.execute('SELECT MIN(expires_at,idle_until) AS deadline FROM sessions WHERE token=?', (token,)).fetchone()
        return max(0.0, row['deadline'] - time.time()) if row and row['deadline'] else 0.0
    finally:
        conn.close()


async def is_valid_session(token: str | None) -> bool:
    return panel_remaining(token) > 0

async def destroy_session(token: str | None):
    if token:
        conn = get_db()
        try:
            conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
            conn.commit()
        finally:
            conn.close()

async def clear_expired_sessions():
    conn = get_db()
    try:
        now = time.time()
        conn.execute("DELETE FROM sessions WHERE expires_at <= ? OR idle_until IS NULL OR idle_until <= ?", (now, now))
        conn.commit()
    finally:
        conn.close()

async def require_auth(request: Request):
    token = request.cookies.get(SESSION_COOKIE)
    if not await is_valid_session(token):
        raise HTTPException(status_code=401, detail="unauthorized")
    return token

async def keep_alive():
    global http_client
    while True:
        await asyncio.sleep(600)
        try:
            await clear_expired_sessions()
            domain = get_domain()
            if domain and domain != "localhost" and http_client is not None:
                await http_client.get(f"https://{domain}/health")
        except Exception:
            pass

# Karasu 05: one shared sampler per server worker. No per-request CPU sleeps.
from pathlib import Path as _MetricPath

_kr_sample = None
_kr_sampler = None


def _kr_read(path):
    try:
        return path.read_text(encoding='ascii').strip()
    except (OSError, UnicodeError):
        return ''


def _kr_ancestors(root, relative):
    # Namespaced cgroups often expose '/' even when mounted below a host slice.
    parts = _MetricPath(relative.lstrip('/')).parts
    p = root.joinpath(*parts) if '..' not in parts else root
    if not p.is_dir():
        p = root
    result = [p]
    while p != root:
        p = p.parent
        result.append(p)
    return result


def _kr_groups(root=_MetricPath('/sys/fs/cgroup'), proc=_MetricPath('/proc/self/cgroup')):
    # Unified cgroup v2, legacy v1 and mixed controller layouts.
    scopes = {}
    for line in _kr_read(proc).splitlines():
        fields = line.split(':', 2)
        if len(fields) != 3:
            continue
        _, names, subpath = fields
        if not names:
            tree = root if (root/'cgroup.controllers').exists() else root/'unified'
            if tree.is_dir():
                scopes['v2'] = _kr_ancestors(tree, subpath)
        else:
            for key in names.split(','):
                if key not in ('cpu', 'cpuacct', 'cpuset', 'memory'):
                    continue
                for name in (key, names, ','.join(reversed(names.split(',')))):
                    if (root/name).is_dir():
                        scopes[key] = _kr_ancestors(root/name, subpath)
                        break
    return scopes


def _kr_cores(mask):
    count = 0
    for item in mask.split(','):
        if not item:
            continue
        rng = item.split('-')
        count += int(rng[-1]) - int(rng[0]) + 1
    return count


def _kr_cpu_source(groups):
    # A finite quota is in cpu-seconds per wall second, including fractional CPUs.
    unified = 'cpu' not in groups
    paths = groups.get('cpu') or groups.get('v2', [])
    capacity = psutil.cpu_count(logical=True) or os.cpu_count() or 1
    ceilings = []
    for p in paths:
        if unified:
            pair = _kr_read(p/'cpu.max').split()
            if len(pair) != 2 or pair[0] == 'max':
                continue
            quota, period = map(int, pair)
        else:
            quota = int(_kr_read(p/'cpu.cfs_quota_us') or -1)
            period = int(_kr_read(p/'cpu.cfs_period_us') or 0)
        if quota > 0 and period > 0:
            ceilings.append(quota / period)
    for p in groups.get('cpuset', paths):
        mask = _kr_read(p/'cpuset.cpus.effective') or _kr_read(p/'cpuset.effective_cpus') or _kr_read(p/'cpuset.cpus')
        permitted = _kr_cores(mask)
        if 0 < permitted < capacity:
            ceilings.append(permitted)
    if paths and ceilings:
        cpus = min(capacity, *ceilings)
        if unified:
            data = dict(row.split() for row in _kr_read(paths[0]/'cpu.stat').splitlines())
            seconds = int(data['usage_usec']) / 1_000_000
        else:
            usage = groups.get('cpuacct', paths)[0] / 'cpuacct.usage'
            seconds = int(_kr_read(usage)) / 1_000_000_000
        return ('cgroup', cpus, seconds)
    # Host or VM: psutil's aggregate times, not the panel process or a remote node.
    return ('host', capacity, psutil.cpu_times()._asdict())


def _kr_cpu_delta(before, current, elapsed):
    if not before or before[:2] != current[:2] or elapsed < 0.25 or elapsed > 6:
        return None
    scope, cpus, latest = current
    old = before[2]
    if scope == 'cgroup':
        if latest < old:
            return None
        percent = 100 * (latest - old) / (elapsed * cpus)
    else:
        # Linux reports guest times twice; iowait, like idle, is not busy time.
        diff = {k: max(0.0, v - old[k]) for k, v in latest.items()
                if k not in ('guest', 'guest_nice')}
        total = sum(diff.values())
        if total <= 0:
            return None
        percent = 100 * (total - diff['idle'] - diff.get('iowait', 0)) / total
    return round(min(100.0, max(0.0, percent)), 1)


def _kr_memory(groups):
    unified = 'memory' not in groups
    paths = groups.get('memory') or groups.get('v2', [])
    limits = []
    for p in paths:
        raw = _kr_read(p/('memory.max' if unified else 'memory.limit_in_bytes'))
        if raw not in ('', 'max') and 0 < int(raw) < 2**60:
            limits.append(int(raw))
    if limits:
        # Same cgroup as the panel, including charged cache. Swap is not added.
        used = int(_kr_read(paths[0]/('memory.current' if unified else 'memory.usage_in_bytes')))
        total = min(limits)
        scope = 'cgroup'
    else:
        vm = psutil.virtual_memory()
        total = vm.total
        used = total - vm.available
        scope = 'host'
    if total <= 0 or used < 0:
        raise ValueError('invalid RAM counters')
    return dict(memory_percent=round(min(100.0, 100 * used / total), 1),
                memory_used=used, memory_total=total, memory_scope=scope)


def _kr_collect(previous, groups):
    values = {'cpu_percent': None, 'memory_percent': None}
    cpu = None
    try:
        cpu = _kr_cpu_source(groups)
        stamp = time.monotonic()
        values.update(cpu_scope=cpu[0], cpu_cores=cpu[1])
        if previous:
            dt = stamp - previous[0]
            values.update(cpu_percent=_kr_cpu_delta(previous[1], cpu, dt), cpu_seconds=round(dt, 2))
    except (OSError, ValueError, KeyError, psutil.Error, NotImplementedError):
        cpu = None
        stamp = time.monotonic()
    try:
        values.update(_kr_memory(groups))
    except (OSError, ValueError, psutil.Error, NotImplementedError):
        pass
    return (stamp, cpu), values


async def _kr_sample_loop():
    global _kr_sample
    previous = None
    groups = None
    refresh_at = 0.0
    while True:
        start = time.monotonic()
        try:
            if groups is None or start >= refresh_at:
                groups = await asyncio.to_thread(_kr_groups)
                refresh_at = start + 60
            previous, values = await asyncio.to_thread(_kr_collect, previous, groups)
            _kr_sample = (previous[0], values)
        except Exception as exc:
            logger.warning('Resource reading unavailable: %s', type(exc).__name__)
            previous = groups = _kr_sample = None
        await asyncio.sleep(max(.25, 2 - (time.monotonic() - start)))


def _kr_current():
    snap = _kr_sample
    if snap is None or time.monotonic() - snap[0] > 6:
        return {'cpu_percent': None, 'memory_percent': None}
    return dict(snap[1], sample_age=round(time.monotonic() - snap[0], 2))


@app.get('/api/dashboard/resources')
async def dashboard_resources(_=Depends(require_auth)):
    return JSONResponse(_kr_current(), headers={'Cache-Control': 'private, no-store'})


@app.on_event("startup")
async def startup():
    global http_client
    init_db()
    global ip_sweeper, presence_task
    ip_seats.db.init()
    ip_sweeper = asyncio.create_task(ip_seats.sweep())
    global _dashboard_task, _dashboard_stop, _kr_sampler
    _kr_sampler = asyncio.create_task(_kr_sample_loop())
    _dashboard_stop = asyncio.Event()
    try:
        _dashboard_restore()
    except sqlite3.Error as exc:
        logger.warning('Dashboard history unavailable: %s', exc)
    _dashboard_task = asyncio.create_task(_dashboard_writer())
    load_db()
    init_node_settings()
    presence_task = asyncio.create_task(presence.run())
    init_default_slots()
    migrate_legacy_uuids()
    limits = httpx.Limits(max_connections=500, max_keepalive_connections=100)
    timeout = httpx.Timeout(30.0, connect=10.0)
    http_client = httpx.AsyncClient(limits=limits, timeout=timeout, follow_redirects=True)
    asyncio.create_task(keep_alive())
    asyncio.create_task(github_check_loop())
    asyncio.create_task(usage_cache_updater_loop())
    asyncio.create_task(node_health_check_loop())
    asyncio.create_task(report_usage_to_master_loop())
    await restart_telegram_bot()
    asyncio.create_task(telegram_notifier_cron())
    await ensure_default_link()

@app.on_event("shutdown")
async def shutdown():
    if presence_task:
        presence_task.cancel()
        await asyncio.gather(presence_task, return_exceptions=True)
    if ip_sweeper:
        ip_sweeper.cancel()
        await asyncio.gather(ip_sweeper, return_exceptions=True)
    await ip_seats.stop()
    if _ki_job and not _ki_job.done():
        _ki_job.cancel()
        await asyncio.gather(_ki_job, return_exceptions=True)
    if _kr_sampler:
        _kr_sampler.cancel()
        await asyncio.gather(_kr_sampler, return_exceptions=True)
    if _dashboard_task:
        _dashboard_stop.set()
        await _dashboard_task
    await _dashboard_flush()
    await _stop_telegram_bot()
    await clear_expired_sessions()
    if http_client:
        await http_client.aclose()

import contextvars

_request_host_ctx: contextvars.ContextVar[str] = contextvars.ContextVar(
    "karasu_request_host", default=""
)

def _host_without_port(raw_host: str) -> str:
    h = raw_host.strip()
    if not h:
        return ""
    if h.startswith("["):
        return h.split("]")[0].lstrip("[")
    if h.count(":") == 1:
        return h.split(":", 1)[0]
    return h

@app.middleware("http")
async def _detect_public_host(request: Request, call_next):
    raw_host = (
        request.headers.get("x-forwarded-host", "").split(",")[0].strip()
        or request.headers.get("host", "")
    )
    host_only = _host_without_port(raw_host)
    token = _request_host_ctx.set(host_only) if host_only else None
    try:
        return await call_next(request)
    finally:
        if token is not None:
            _request_host_ctx.reset(token)

def get_domain() -> str:
    ctx_host = _request_host_ctx.get()
    if ctx_host:
        return ctx_host
    return (
        os.environ.get("RENDER_EXTERNAL_URL")
        or os.environ.get("RAILWAY_PUBLIC_DOMAIN")
        or os.environ.get("PUBLIC_DOMAIN")
        or "localhost"
    ).replace("https://", "").replace("http://", "")
    
def generate_vless_link(
    uuid: str,
    remark: str = "エムエムディー",
    address: str = None,
    port: int = None,
    protocol: str = DEFAULT_PROTOCOL,
    fingerprint: str | None = None,
    alpn: str | None = None,
) -> str:
    """می‌سازد share-link متناسب با auth (vless/trojan) و ترابرد انتخاب‌شده
    (ws یا یکی از دو مد XHTTP: packet-up / stream-up). fingerprint/alpn در
    صورت ندادن، از پیش‌فرض‌های خودِ پروتکل استفاده می‌کنن. پورت همیشه 443 است
    و پارامتر port دیگه در نظر گرفته نمی‌شه.

    نکته‌ی مهم: برای هر دو auth، همون uid مخفیِ توی مسیر URL (/ws/{uid} یا
    /xhttp/{mode}/{uid}) واقعاً احراز هویت می‌کنه، نه UUID داخل هدر VLESS یا
    پسورد داخل هدر Trojan (که هیچ‌کدوم سمت سرور چک نمی‌شن) — پس برای Trojan هم
    از همون uid به‌عنوان password توی لینک استفاده می‌کنیم."""
    domain = get_domain()
    addr = address if address else domain

    protocol = normalize_protocol(protocol)
    auth, transport = split_protocol(protocol)

    fp = (fingerprint or DEFAULT_FINGERPRINT).strip().lower() or DEFAULT_FINGERPRINT
    if fp not in FINGERPRINTS:
        fp = DEFAULT_FINGERPRINT

    alpn_val = (alpn or "").strip()
    if alpn_val not in ALPN_OPTIONS:
        alpn_val = DEFAULT_ALPN_BY_PROTOCOL.get(protocol, "http/1.1")

    # پورت ثابت و همیشه 443 — هر مقدار ورودی نادیده گرفته می‌شه
    use_port = DEFAULT_PORT

    if transport == "ws":
        path = f"/ws/{auth}/{uuid}?ed=2048"
        base_params = {"security": "tls", "type": "ws", "host": domain, "path": path, "sni": domain, "fp": fp, "alpn": alpn_val}
    else:
        # xhttp-packet-up / xhttp-stream-up
        mode = transport.replace("xhttp-", "")  # packet-up | stream-up
        path = f"/xhttp/{auth}/{mode}/{uuid}"
        base_params = {"security": "tls", "type": "xhttp", "mode": mode, "host": domain, "path": path, "sni": domain, "fp": fp, "alpn": alpn_val}

    if auth == "vless":
        params = {"encryption": "none", **base_params}
        scheme = "vless"
    else:
        # trojan:// user-info بخش، password هست نه uuid؛ چون سمت سرور چک نمی‌شه از
        # همون uid استفاده می‌کنیم تا برای کاربر هم مشخص و یکتا بمونه.
        params = base_params
        scheme = "trojan"

    query = "&".join(f"{k}={quote(str(v))}" for k, v in params.items())
    return f"{scheme}://{uuid}@{addr}:{use_port}?{query}#{quote(remark)}"


def link_for_variant(link: dict, uid: str, auth: str, address: str = None) -> str | None:
    """اگه variant مربوط به این auth (vless/trojan) روی این لینک فعال باشه، share-link
    مربوطه رو می‌سازه؛ وگرنه None برمی‌گردونه."""
    variant = sanitize_variants(link.get("variants")).get(auth)
    if not variant or not variant.get("enabled"):
        return None
    protocol = f"{auth}-{variant['transport']}"
    return generate_vless_link(
        uid,
        remark=f"{link.get('label', '')}",
        address=address,
        protocol=protocol,
        fingerprint=variant.get("fingerprint"),
        alpn=variant.get("alpn"),
    )

def links_for_all_variants(link: dict, uid: str, address: str = None) -> list[str]:
    """برای هر auth فعال روی این لینک، یک share-link می‌سازه (ممکنه ۱ یا ۲ تا خروجی بده)."""
    out = []
    for auth in AUTH_TYPES:
        share_link = link_for_variant(link, uid, auth, address=address)
        if share_link:
            out.append(share_link)
    return out

def uptime() -> str:
    secs = int(time.time() - stats["start_time"])
    h, m, s = secs // 3600, (secs % 3600) // 60, secs % 60
    return f"{h:02d}:{m:02d}:{s:02d}"

def parse_size_to_bytes(value: float, unit: str) -> int:
    unit = unit.upper()
    if unit == "GB": return int(value * 1024 * 1024 * 1024)
    if unit == "MB": return int(value * 1024 * 1024)
    if unit == "KB": return int(value * 1024)
    return int(value)

def parse_expires_at(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        normalised = raw.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalised)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None

def seconds_until_expiry(expires_at_str: str | None) -> int | None:
    exp = parse_expires_at(expires_at_str)
    if exp is None:
        return None
    remaining = (exp - datetime.now(timezone.utc)).total_seconds()
    return max(0, int(remaining))

async def ensure_default_link():
    async with LINKS_LOCK:
        if not LINKS:
            LINKS[str(uuid.uuid4())] = {
                "label": "エムエムディー",
                "limit_bytes": 0,
                "used_bytes": 0,
                "max_connections": 0,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "active": True,
                "expires_at": None,
                "variants": default_variants(),
                "port": DEFAULT_PORT,
            }

async def find_uid_by_label(label: str) -> str | None:
    async with LINKS_LOCK:
        for uid, data in LINKS.items():
            if data["label"] == label:
                return uid
    return None

_UUID_RE = re.compile(r'^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$')

def migrate_legacy_uuids():
    """One-time migration: older versions of this panel used the link's label
    as its VLESS uuid (e.g. 'Default', 'Ali'). Modern clients (Hiddify, Clash
    Meta, and other sing-box/Xray-based apps) reject non-UUID ids outright.
    This rewrites any such legacy link to use a real UUID, keeping its label,
    quota, usage, and expiry intact."""
    conn = get_db()
    try:
        changed = False
        for old_uid, link in list(LINKS.items()):
            if _UUID_RE.match(old_uid):
                continue
            new_uid = str(uuid.uuid4())
            conn.execute("DELETE FROM links WHERE uuid = ?", (old_uid,))
            conn.execute("""
                INSERT OR REPLACE INTO links (uuid, label, limit_bytes, used_bytes, max_connections, created_at, active, expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (new_uid, link["label"], link["limit_bytes"], link["used_bytes"],
                  link.get("max_connections", 0), link["created_at"],
                  1 if link.get("active", True) else 0, link.get("expires_at")))
            del LINKS[old_uid]
            LINKS[new_uid] = link
            changed = True
            logger.info(f"Migrated legacy link '{link['label']}' to a standard UUID.")
        if changed:
            conn.commit()
    except Exception as e:
        logger.error(f"Error migrating legacy uuids: {e}")
    finally:
        conn.close()

def ip_account_limit(uid):
    row = LINKS.get(uid)
    if not row or not row.get('active'):
        return None
    expires = parse_expires_at(row.get('expires_at'))
    if expires is not None and expires <= datetime.now(timezone.utc):
        return None
    return max(0, int(row.get('max_connections') or 0))


ip_sweeper = None
ip_seats = ip_slots.Seats(ip_slots.Registry(DB_FILE, CONFIG['secret']), CONFIG,
                          ip_account_limit, lambda: http_client)
presence = ip_slots.Presence(ip_seats)
presence_task = None


async def online_snapshot():
    snapshot = await presence.counts()
    if snapshot is None:
        return None
    return {uid:n for uid,n in snapshot.items() if n and ip_account_limit(uid) is not None}


@app.post('/api/node/ip-seats')
async def ip_seat_api(request: Request):
    mine = CONFIG.get('my_api_token') or ''
    supplied = request.headers.get('X-Node-Token', '')
    if not mine or not secrets.compare_digest(mine.encode(), supplied.encode()):
        raise HTTPException(401, 'Unauthorized')
    if get_panel_role() != 'master':
        raise HTTPException(409, 'Not the master')
    body = await request.json()
    if not isinstance(body, dict):
        raise HTTPException(400, 'Invalid request')
    op = body.get('op')
    if op == 'traffic':
        return {'result': presence.accept(body.get('rows'))}
    if op == 'presence':
        return JSONResponse({'result': await online_snapshot()}, headers={'Cache-Control':'no-store'})
    if op == 'counts':
        return JSONResponse({'result': await ip_seats.local('counts')}, headers={'Cache-Control':'no-store'})
    uid, holder = body.get('uid'), body.get('holder')
    if (op not in ('take','renew','drop') or not isinstance(uid,str) or not 1 <= len(uid) <= 128
            or not isinstance(holder,str) or not re.fullmatch('[0-9a-f]{32}',holder)):
        raise HTTPException(400, 'Invalid request')
    return {'result': await ip_seats.local(op, uid, ip_slots.ip_text(body.get('ip')), holder)}


def get_request_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    if request.client:
        return request.client.host
    return "unknown"

async def remove_ip_from_link(uid: str, ip: str):
    async with connections_lock:
        if uid in link_ip_map:
            link_ip_map[uid].discard(ip)
            if not link_ip_map[uid]:
                link_ip_map.pop(uid, None)

async def close_connections_for_link(uid: str):
    async with connections_lock:
        to_close = [cid for cid, info in connections.items() if info.get("uuid") == uid]
    for cid in to_close:
        ws = connection_sockets.get(cid)
        if ws:
            try:
                await ws.close(code=1000, reason="link deleted")
            except Exception:
                pass
        async with connections_lock:
            connections.pop(cid, None)
        connection_sockets.pop(cid, None)
    async with connections_lock:
        link_ip_map.pop(uid, None)

def _is_admin_chat(chat_id, admin_id) -> bool:
    if str(chat_id) != str(admin_id):
        logger.warning(
            f"Telegram Bot: ignored message from chat_id={chat_id} "
            f"(configured admin_id={admin_id!r} does not match)"
        )
        return False
    return True

async def _stop_telegram_bot():
    global bot, bot_polling_task
    if bot is not None:
        try:
            bot.stop_polling()
        except Exception:
            pass
    if bot_polling_task is not None and not bot_polling_task.done():
        bot_polling_task.cancel()
        try:
            await bot_polling_task
        except (asyncio.CancelledError, Exception):
            pass
    bot = None
    bot_polling_task = None

async def restart_telegram_bot():
    global bot, bot_polling_task
    if not TELEBOT_AVAILABLE:
        logger.warning("Telegram Bot is disabled because pyTelegramBotAPI library is not installed.")
        return

    await _stop_telegram_bot()

    token = CONFIG.get("telegram_token")
    admin_id = CONFIG.get("telegram_admin_id")
    if not token or not admin_id:
        logger.info("Telegram Bot configuration is incomplete. Disabled.")
        return

    logger.info("Restarting Telegram Bot with official library...")
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            await client.get(f"https://api.telegram.org/bot{token}/deleteWebhook?drop_pending_updates=true")
            me_resp = await client.get(f"https://api.telegram.org/bot{token}/getMe")
            me_data = me_resp.json()
            if not me_data.get("ok"):
                logger.error(f"Telegram Bot: token rejected by Telegram ({me_data.get('description')}). Bot NOT started.")
                return
            logger.info(f"Telegram Bot: token verified, connected as @{me_data['result'].get('username')}")
    except Exception as e:
        logger.error(f"Telegram Bot: could not reach Telegram API, bot NOT started: {e}")
        return

    bot = AsyncTeleBot(token)

    @bot.message_handler(commands=['start'])
    async def cmd_start(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        await bot.send_message(message.chat.id, L("welcome"), parse_mode="HTML", reply_markup=build_main_keyboard())

    @bot.message_handler(commands=['stats'])
    async def cmd_stats(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        s_data = await get_internal_stats()
        await bot.send_message(message.chat.id, make_stats_text(s_data), parse_mode="HTML")

    @bot.message_handler(commands=['users'])
    async def cmd_users(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        utext = await make_users_text()
        await bot.send_message(message.chat.id, utext, parse_mode="HTML")

    @bot.message_handler(commands=['top'])
    async def cmd_top(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        utext = await make_top_users_text()
        await bot.send_message(message.chat.id, utext, parse_mode="HTML")

    @bot.message_handler(commands=['create'])
    async def cmd_create(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_create_command(message.text)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.message_handler(commands=['addaddr'])
    async def cmd_addaddr(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_addaddr_command(message.text)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.message_handler(commands=['disable'])
    async def cmd_disable(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_toggle_command(message.text, False)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.message_handler(commands=['enable'])
    async def cmd_enable(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_toggle_command(message.text, True)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.message_handler(commands=['reset'])
    async def cmd_reset(message):
        if not _is_admin_chat(message.chat.id, admin_id):
            return
        resp = await handle_reset_command(message.text)
        await bot.send_message(message.chat.id, resp, parse_mode="HTML")

    @bot.callback_query_handler(func=lambda call: True)
    async def handle_callback(call):
        if not _is_admin_chat(call.message.chat.id, admin_id):
            return
        await bot.answer_callback_query(call.id)

        if call.data == "tg_lang_toggle":
            CONFIG["bot_lang"] = "fa" if bot_lang() == "en" else "en"
            await save_db()
            await bot.send_message(call.message.chat.id, L("lang_switched"), parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_stats":
            s_data = await get_internal_stats()
            await bot.send_message(call.message.chat.id, make_stats_text(s_data), parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_users":
            utext = await make_users_text()
            await bot.send_message(call.message.chat.id, utext, parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_top":
            utext = await make_top_users_text()
            await bot.send_message(call.message.chat.id, utext, parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_create_guide":
            await bot.send_message(call.message.chat.id, L("create_guide"), parse_mode="HTML", reply_markup=build_main_keyboard())
        elif call.data == "tg_add_ip_guide":
            await bot.send_message(call.message.chat.id, L("addip_guide"), parse_mode="HTML", reply_markup=build_main_keyboard())

    async def _run_polling(bot_instance):
        try:
            await bot_instance.infinity_polling()
        except Exception as e:
            logger.error(f"Telegram Bot: polling loop stopped unexpectedly: {e}")

    bot_polling_task = asyncio.create_task(_run_polling(bot))
    logger.info("Telegram Bot is now polling for updates.")

async def send_tg_message(text: str):
    global bot
    admin_id = CONFIG.get("telegram_admin_id")
    if bot and admin_id:
        try:
            await bot.send_message(admin_id, text, parse_mode="HTML")
        except Exception as e:
            logger.error(f"Error sending TG notification: {e}")

def _notify_connections_enabled() -> bool:
    return str(CONFIG.get("notify_connections", "0")) in ("1", "true", "True")

async def _log_connection_event(event: str, label: str, uid: str, ip: str, extra: str = ""):
    """Logs every client connect/disconnect and, if enabled in Settings,
    forwards the same event to the admin via Telegram."""
    verb = "Connected" if event == "connect" else "Disconnected"
    suffix = f" - {extra}" if extra else ""
    logger.info(f"{verb}: link='{label}' ({uid}) from {ip}{suffix}")
    if _notify_connections_enabled():
        icon = "🟢" if event == "connect" else "🔴"
        verb_fa = "متصل شد" if event == "connect" else "قطع اتصال شد"
        msg = f"{icon} <b>{html.escape(label)}</b> {verb_fa}\nIP: <code>{html.escape(ip)}</code>"
        if extra:
            msg += f"\n{html.escape(extra)}"
        await send_tg_message(msg)

def fmt_exp_py(ea: str | None) -> str:
    if not ea:
        return "∞"
    exp = parse_expires_at(ea)
    if not exp:
        return "∞"
    diff = exp - datetime.now(timezone.utc)
    seconds = diff.total_seconds()
    if seconds <= 0:
        return "Expired"
    days = int(seconds // 86400)
    if days > 0:
        return f"{days}d"
    hours = int(seconds // 3600)
    if hours > 0:
        return f"{hours}h"
    minutes = int(seconds // 60)
    return f"{minutes}m"

    # ═══════════════════════════════════════════════════════════════════════
# 🧊 Total Usage Cache (Master + Nodes)
# ═══════════════════════════════════════════════════════════════════════
_node_usage_cache: dict = {}  # {uid: (total_bytes, last_refresh_ts)}
_NODE_USAGE_CACHE_TTL = 5  # ثانیه

def get_cached_node_usage(uid: str) -> int:
    """مصرف Nodeها رو از cache برمی‌گردونه (فوری — هرگز بلاک نمی‌کنه)."""
    cached = _node_usage_cache.get(uid)
    if cached:
        return cached[0]
    # اگه cache خالیه، صفر برگردون (به‌جای صدا زدن DB)
    return 0


def get_total_node_usage(uid: str) -> int:
    """جمع مصرف همه نودها برای این کاربر رو برمی‌گردونه (بدون Master)."""
    conn = get_db()
    try:
        cur = conn.execute(
            "SELECT COALESCE(SUM(used_bytes), 0) as total FROM node_usage WHERE uuid = ?",
            (uid,)
        )
        row = cur.fetchone()
        return int(row["total"] or 0) if row else 0
    except Exception as e:
        logger.warning(f"[USAGE] get_total_node_usage failed for {uid[:8]}: {e}")
        return 0
    finally:
        conn.close()


async def get_total_usage(uid: str) -> int:
    """جمع مصرف Master + همه Nodeها رو از cache برمی‌گردونه (فوری).
    
    cache توسط usage_cache_updater_loop هر ۳۰ ثانیه آپدیت می‌شه.
    """
    master_used = 0
    link = LINKS.get(uid)
    if link:
        master_used = int(link.get("used_bytes", 0))
    
    # ⭐ فقط از cache بخون (فوری — زیر ۱ میلی‌ثانیه)
    return master_used + get_cached_node_usage(uid)


def invalidate_node_usage_cache(uid: str | None = None):
    """cache مصرف رو پاک کن. اگه uid بدی، فقط اون کاربر پاک می‌شه."""
    if uid:
        _node_usage_cache.pop(uid, None)
    else:
        _node_usage_cache.clear()


async def get_internal_stats():
    async with connections_lock:
        conn_count = len(connections)
    return {
        "active_connections": conn_count,
        "total_traffic_mb": round(stats["total_bytes"] / (1024 * 1024), 2),
        "total_requests": stats["total_requests"],
        "total_errors": stats["total_errors"],
        "uptime": uptime(),
        "links_count": len(LINKS),
        "domain": get_domain(),
        **{key: value for key, value in _kr_current().items() if key in ("cpu_percent", "memory_percent")},
    }

def make_stats_text(s_data) -> str:
    def metric(value):
        return "—" if value is None else f"{value:.1f}%"
    return L(
        "stats",
        domain=s_data.get("domain", "-"),
        cpu=metric(s_data.get("cpu_percent")),
        mem=metric(s_data.get("memory_percent")),
        uptime=s_data.get("uptime", "-"),
        active=s_data.get("active_connections", 0),
        traffic=s_data.get("total_traffic_mb", 0),
        links=s_data.get("links_count", 0),
    )

async def make_users_text() -> str:
    lines = [L("users_title")]
    async with LINKS_LOCK:
        items = list(LINKS.items())

    if not items:
        return L("no_inbounds")

    for uid, data in items:
        used = _fmt_bytes(data["used_bytes"])
        limit = _fmt_bytes(data["limit_bytes"]) if data["limit_bytes"] > 0 else "∞"
        ex = fmt_exp_py(data.get("expires_at"))
        status = L("status_on") if data["active"] else L("status_off")
        lines.append(L("users_line", label=data['label'], used=used, limit=limit, exp=ex, status=status))

    return "\n".join(lines[:35])

async def make_top_users_text() -> str:
    lines = [L("top_title")]
    async with LINKS_LOCK:
        items = list(LINKS.items())
    if not items:
        return L("no_inbounds")

    sorted_items = sorted(items, key=lambda x: x[1].get("used_bytes", 0), reverse=True)[:5]
    for i, (uid, data) in enumerate(sorted_items, 1):
        used = _fmt_bytes(data["used_bytes"])
        limit = _fmt_bytes(data["limit_bytes"]) if data["limit_bytes"] > 0 else "∞"
        lines.append(L("top_line", i=i, label=data['label'], used=used, limit=limit))
    return "\n".join(lines)

async def handle_create_command(text: str):
    parts = text.split()
    if len(parts) < 2:
        return L("create_format")
    label = parts[1]
    if not re.match(r'^[a-zA-Z0-9\-_. \u0600-\u06FF\u200c\u200d\u2600-\u27BF\uFE0F\U0001F300-\U0001F5FF\U0001F600-\U0001F64F\U0001F680-\U0001F6FF\U0001F900-\U0001F9FF\U0001FA00-\U0001FAFF\U0001F1E6-\U0001F1FF\s]+$', label, re.UNICODE,):
        return L("create_bad_name")

    limit_value = 0.0
    days_valid = 0

    if len(parts) >= 3:
        try:
            limit_value = float(parts[2])
        except ValueError:
            return L("create_bad_limit")

    if len(parts) >= 4:
        try:
            days_valid = int(parts[3])
        except ValueError:
            return L("create_bad_days")

    async with LINKS_LOCK:
        if any(v["label"] == label for v in LINKS.values()):
            return L("create_exists", label=label)

    limit_bytes = 0 if limit_value <= 0 else parse_size_to_bytes(limit_value, "GB")
    expires_at = None
    if days_valid > 0:
        expires_at = (datetime.now(timezone.utc) + timedelta(days=days_valid)).isoformat()

    uid = str(uuid.uuid4())
    async with LINKS_LOCK:
        LINKS[uid] = {
            "label": label,
            "limit_bytes": limit_bytes,
            "used_bytes": 0,
            "max_connections": 0,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "active": True,
            "expires_at": expires_at,
            "variants": {
                "vless": {"enabled": True, "transport": "ws", "fingerprint": "chrome", "alpn": "h3"},
                "trojan": {"enabled": False, "transport": "ws", "fingerprint": "chrome", "alpn": "h3"},
            },
            "port": DEFAULT_PORT,
        }

    await save_db()
    vless_link = "\n".join(links_for_all_variants(LINKS[uid], uid))
    sub_url = f"https://{get_domain()}/sub/{uid}"

    quota_str = _fmt_bytes(limit_bytes) if limit_bytes > 0 else L("unlimited")
    expiry_str = L("days_fmt", days=days_valid) if days_valid > 0 else L("unlimited")

    return L(
        "create_success",
        label=label, quota=quota_str, expiry=expiry_str,
        vless=vless_link, sub=sub_url,
    )

async def handle_addaddr_command(text: str) -> str:
    parts = text.split()
    if len(parts) < 2:
        return L("addaddr_format")
    addr = parts[1].strip()
    if not re.match(r'^[a-zA-Z0-9\-_. ]+$', addr):
        return L("addaddr_invalid")
    async with CUSTOM_ADDRESSES_LOCK:
        if addr in CUSTOM_ADDRESSES:
            return L("addaddr_exists", addr=addr)
        CUSTOM_ADDRESSES.append(addr)
    await save_db()
    return L("addaddr_success", addr=addr)

async def handle_toggle_command(text: str, active_state: bool) -> str:
    parts = text.split()
    if len(parts) < 2:
        action_name = "enable" if active_state else "disable"
        return L("toggle_format", action=action_name)
    name = parts[1].strip()
    uid = await find_uid_by_label(name)
    if uid is None:
        return L("not_found", name=name)
    async with LINKS_LOCK:
        LINKS[uid]["active"] = active_state
    await save_db()
    state_str = L("state_enabled") if active_state else L("state_disabled")
    return L("toggle_success", name=name, state=state_str)

async def handle_reset_command(text: str) -> str:
    parts = text.split()
    if len(parts) < 2:
        return L("reset_format")
    name = parts[1].strip()
    uid = await find_uid_by_label(name)
    if uid is None:
        return L("not_found", name=name)
    async with LINKS_LOCK:
        LINKS[uid]["used_bytes"] = 0
    notified_uids.discard(f"quota_{name}")
    await save_db()
    return L("reset_success", name=name)

async def telegram_notifier_cron():
    while True:
        try:
            token = CONFIG.get("telegram_token")
            admin_id = CONFIG.get("telegram_admin_id")
            if not token or not admin_id:
                await asyncio.sleep(60)
                continue

            async with LINKS_LOCK:
                items = list(LINKS.items())
            
            for uid, data in items:
                if not data["active"]:
                    continue
                
                master_used = data["used_bytes"]
                limit = data["limit_bytes"]
                label = data["label"]

                # مصرف کل شامل نودها
                used = master_used + get_cached_node_usage(uid)
                
                if limit > 0 and used >= limit:
                    notif_key = f"quota_{uid}"
                    if notif_key not in notified_uids:
                        msg = L("quota_alert", label=label, used=_fmt_bytes(used), limit=_fmt_bytes(limit))
                        await send_tg_message(msg)
                        notified_uids.add(notif_key)
                        await create_notification(
                            type="quota",
                            title=f"Quota exceeded: {label}",
                            message=f"{label} used {_fmt_bytes(used)} of {_fmt_bytes(limit)}",
                        )
                
                expires_at_str = data.get("expires_at")
                if expires_at_str:
                    exp = parse_expires_at(expires_at_str)
                    if exp and exp < datetime.now(timezone.utc):
                        notif_key = f"expiry_{uid}"
                        if notif_key not in notified_uids:
                            msg = L("expiry_alert", label=label, exp=expires_at_str)
                            await send_tg_message(msg)
                            notified_uids.add(notif_key)
                            await create_notification(
                                type="expiry",
                                title=f"Expired: {label}",
                                message=f"{label} has expired on {expires_at_str}",
                            )
                            
        except Exception as e:
            logger.error(f"Error in notification cron: {e}")
            
        await asyncio.sleep(60)

@app.get("/", response_class=HTMLResponse)
async def root():
    return HTMLResponse(content='''<!DOCTYPE html>
<html>
<head>
<title>エムエディー</title>
<meta charset="UTF-8">
<style>
  *{margin:0;padding:0}
  html,body{height:100%;width:100%;overflow:hidden;background:#000}
  #intro-video{
    position:fixed;
    top:0;
    left:0;
    width:100vw;
    height:100vh;
    object-fit:cover;
    z-index:1;
  }
  .fallback{
    position:fixed;
    top:0;
    left:0;
    width:100%;
    height:100%;
    background:#000 url('/client/jet_website_under_1mb.jpg') no-repeat center center;
    background-size:cover;
    z-index:0;
  }
</style>
</head>
<body>
<div class="fallback"></div>
<video id="intro-video" autoplay muted loop playsinline preload="auto" webkit-playsinline>
  <source src="/client/intro.mp4" type="video/mp4">
</video>
<script>
  (function(){
    var v = document.getElementById('intro-video');
    if(!v) return;

    var playPromise = v.play();

    if (playPromise !== undefined) {
      playPromise.then(function(){
        console.log('Video playing');
      }).catch(function(err){
        console.log('Autoplay blocked:', err);
        document.addEventListener('click', function(){
          v.play();
        }, { once: true });
        document.addEventListener('touchstart', function(){
          v.play();
        }, { once: true });
      });
    }

    v.addEventListener('error', function(){
      console.log('Video failed to load');
      v.style.display = 'none';
    });
  })();
</script>
</body>
</html>''')
@app.get("/health")
async def health():
    async with connections_lock:
        conn_count = len(connections)
    return {"status": "ok", "connections": conn_count, "uptime": uptime()}

@app.get("/api/ping-check")
async def ping_check(host: str, port: int = 443):
    """Measures real TCP connect latency to a config's host from the panel's
    own server/network (not the visitor's browser), so results reflect the
    server's actual reachability instead of being limited by browser CORS."""
    if port < 1 or port > 65535:
        return {"host": host, "port": port, "ms": None, "reachable": False}
    start = time.time()
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=5.0)
        ms = round((time.time() - start) * 1000)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        return {"host": host, "port": port, "ms": ms, "reachable": True}
    except Exception:
        return {"host": host, "port": port, "ms": None, "reachable": False}

PANEL_FAILURE_LIMIT = 5
PANEL_FAILURE_WINDOW = 15 * 60
PANEL_LOGIN_PAUSE = 5 * 60


def panel_login_decision(request: Request, password: str) -> tuple[bool, int]:
    """Return (accepted, retry seconds). Only trust the ASGI client identity.

    The ASGI server must be configured with the actual trusted proxy hops.
    Serialize check and update in SQLite, including across worker processes.
    """
    import math
    peer = request.client.host if request.client else 'unknown'
    bucket = hashlib.sha256(peer.encode('utf-8')).hexdigest()
    conn = get_db()
    try:
        with conn:
            conn.execute('BEGIN IMMEDIATE')
            now = time.time()
            conn.execute('DELETE FROM panel_login_limits WHERE discard_at <= ?', (now,))
            record = conn.execute('SELECT failures, blocked_until FROM panel_login_limits WHERE peer = ?', (bucket,)).fetchone()
            if record and record['blocked_until'] > now:
                return False, math.ceil(record['blocked_until'] - now)
            if secrets.compare_digest(hash_password(password), AUTH['password_hash']):
                conn.execute('DELETE FROM panel_login_limits WHERE peer=?', (bucket,))
                return True, 0
            times = json.loads(record['failures']) if record else []
            times = [t for t in times if t > now - PANEL_FAILURE_WINDOW]
            times.append(now)
            pause = PANEL_LOGIN_PAUSE if len(times) >= PANEL_FAILURE_LIMIT else 0
            until = now + pause if pause else 0.0
            conn.execute('INSERT OR REPLACE INTO panel_login_limits (peer, failures, blocked_until, discard_at) VALUES (?,?,?,?)',
                         (bucket, json.dumps([] if pause else times), until, until or now + PANEL_FAILURE_WINDOW))
            return False, pause
    finally:
        conn.close()


@app.post("/api/login")
async def api_login(request: Request):
    body = await request.json()
    password = str(body.get("password") or "")
    ip = get_request_ip(request)
    accepted, retry = panel_login_decision(request, password)
    if retry:
        raise HTTPException(status_code=429, detail="Login temporarily limited",
                            headers={"Retry-After": str(retry), "Cache-Control": "no-store"})
    if not accepted:
        await send_tg_message(f"⚠️ <b>تلاش ناموفق برای ورود به پنل</b>\nIP: <code>{html.escape(ip)}</code>")
        raise HTTPException(status_code=401, detail="Invalid password")
    token = await create_session()
    resp = JSONResponse({"ok": True})
    resp.set_cookie(key=SESSION_COOKIE, value=token, max_age=SESSION_TTL, httponly=True, samesite="lax", path="/")
    await send_tg_message(f"🟢 <b>ورود ادمین به پنل</b>\nIP: <code>{html.escape(ip)}</code>")
    return resp

@app.post("/api/logout")
async def api_logout(request: Request):
    token = request.cookies.get(SESSION_COOKIE)
    await destroy_session(token)
    resp = JSONResponse({"ok": True})
    resp.delete_cookie(SESSION_COOKIE, path="/")
    await send_tg_message(f"🔴 <b>خروج ادمین از پنل</b>\nIP: <code>{html.escape(get_request_ip(request))}</code>")
    return resp

@app.get("/api/me")
async def api_me(request: Request):
    left = panel_remaining(request.cookies.get(SESSION_COOKIE))
    return JSONResponse({"authenticated": left > 0, "idleMs": int(left * 1000)},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/panel-activity")
async def panel_activity(request: Request):
    # A delayed trailing event must not count the batching delay as activity.
    age = request.headers.get('x-panel-activity-ms', '')
    if not age.isascii() or not age.isdigit() or len(age) > 6 or int(age) >= PANEL_IDLE_SECONDS * 1000:
        raise HTTPException(status_code=400, detail='Invalid activity interval')
    left = panel_remaining(request.cookies.get(SESSION_COOKIE), int(age))
    if not left:
        raise HTTPException(status_code=401, detail='Login required')
    return JSONResponse({"idleMs": int(left * 1000)}, headers={"Cache-Control": "no-store"})

@app.get("/api/version")
async def api_version():
    gh = await check_github_latest()
    latest = gh.get("tag")
    current = PANEL_VERSION.lstrip("vV")
    update_available = bool(latest) and latest.lstrip("vV") != current
    return {
        "version": PANEL_VERSION,
        "latest_github_version": latest,
        "update_available": update_available,
        "github_url": gh.get("url") or f"https://github.com/{GITHUB_REPO}/releases",
    }

@app.post("/api/change-password")
async def api_change_password(request: Request, _=Depends(require_auth)):
    body = await request.json()
    current = str(body.get("current_password") or "")
    new = str(body.get("new_password") or "")
    if hash_password(current) != AUTH["password_hash"]:
        raise HTTPException(status_code=400, detail="Current password is incorrect")
    if len(new) < 4:
        raise HTTPException(status_code=400, detail="Password must be at least 4 characters")
    AUTH["password_hash"] = hash_password(new)
    await save_db()
    current_token = request.cookies.get(SESSION_COOKIE)
    conn = get_db()
    try:
        conn.execute("DELETE FROM sessions")
        if current_token:
            save_new_panel_session(conn, current_token)
        conn.commit()
    finally:
        conn.close()
    return {"ok": True}

@app.get("/api/settings")
async def get_settings(_=Depends(require_auth)):
    return {
        "telegram_token": CONFIG["telegram_token"],
        "telegram_admin_id": CONFIG["telegram_admin_id"],
        "railway_token": CONFIG.get("railway_token", ""),
        "notify_connections": CONFIG.get("notify_connections", "0") in ("1", "true", "True", True),
    }

@app.post("/api/settings")
async def update_settings(request: Request, _=Depends(require_auth)):
    body = await request.json()
    # Only touch fields the caller actually sent, so saving from one settings
    # form (e.g. just the Telegram fields) doesn't wipe out fields that
    # belong to another form (e.g. the Railway token).
    if "telegram_token" in body:
        CONFIG["telegram_token"] = (body.get("telegram_token") or "").strip()
    if "telegram_admin_id" in body:
        CONFIG["telegram_admin_id"] = (body.get("telegram_admin_id") or "").strip()
    if "railway_token" in body:
        CONFIG["railway_token"] = (body.get("railway_token") or "").strip()
    if "notify_connections" in body:
        CONFIG["notify_connections"] = "1" if body.get("notify_connections") else "0"
    await save_db()
    await restart_telegram_bot()
    return {"ok": True}

# ── Railway / Permanent Database ──────────────────────────────────────────

RAILWAY_API_URL = "https://backboard.railway.com/graphql/v2"

async def _railway_graphql(token: str, query: str, variables: dict = None) -> dict:
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    body = {"query": query}
    if variables:
        body["variables"] = variables
    async with httpx.AsyncClient(timeout=15.0) as client:
        r = await client.post(RAILWAY_API_URL, json=body, headers=headers)
        if r.status_code != 200:
            raise HTTPException(status_code=502, detail=f"Railway API error: {r.status_code}")
        data = r.json()
        if "errors" in data:
            raise HTTPException(status_code=502, detail=data["errors"][0].get("message", "Railway API error"))
        return data.get("data", {})

@app.post("/api/railway/projects")
async def railway_list_projects(request: Request, _=Depends(require_auth)):
    body = await request.json()
    token = body.get("token", "").strip()
    if not token:
        raise HTTPException(status_code=400, detail="Railway token is required")

    projects = []
    seen_ids = set()

    # Personal-account-scoped projects (not inside any workspace)
    personal_data = await _railway_graphql(token, """
        query {
            projects {
                edges { node { id name } }
            }
        }
    """)
    for edge in personal_data.get("projects", {}).get("edges", []):
        node = edge.get("node", {})
        if node.get("id") and node["id"] not in seen_ids:
            seen_ids.add(node["id"])
            projects.append({"id": node["id"], "name": node.get("name", "Unnamed")})

    # Most Railway accounts now keep their projects inside a workspace, so we
    # also need to enumerate workspaces and fetch each one's projects.
    try:
        ws_data = await _railway_graphql(token, """
            query {
                me { workspaces { id name } }
            }
        """)
        workspaces = (ws_data.get("me") or {}).get("workspaces") or []
    except HTTPException:
        # A workspace- or project-scoped token can't call `me`; that's fine,
        # we just skip workspace enumeration and keep whatever we already have.
        workspaces = []

    for ws in workspaces:
        ws_id = ws.get("id")
        if not ws_id:
            continue
        try:
            ws_projects = await _railway_graphql(token, """
                query ($workspaceId: String!) {
                    projects(workspaceId: $workspaceId) {
                        edges { node { id name } }
                    }
                }
            """, {"workspaceId": ws_id})
        except HTTPException:
            continue
        for edge in ws_projects.get("projects", {}).get("edges", []):
            node = edge.get("node", {})
            if node.get("id") and node["id"] not in seen_ids:
                seen_ids.add(node["id"])
                projects.append({"id": node["id"], "name": node.get("name", "Unnamed")})

    return {"projects": projects}

async def _railway_resolve_service(token: str, project_id: str) -> dict:
    """Figures out which service in the project the volume should attach to.

    Railway limits each service to a single volume, and there's no reliable
    way to guess which of a project's services is "the panel" without extra
    input from the user - except that when this app is itself deployed on
    Railway, Railway automatically injects RAILWAY_SERVICE_ID into its own
    environment. We use that for a fully automatic match, and fall back to
    "only one service in the project" when it's not available or doesn't
    belong to this project.
    """
    data = await _railway_graphql(token, """
        query ($id: String!) {
            project(id: $id) {
                services { edges { node { id name } } }
            }
        }
    """, {"id": project_id})
    services = [e["node"] for e in ((data.get("project") or {}).get("services") or {}).get("edges", [])]
    if not services:
        raise HTTPException(status_code=400, detail="No services found in this project.")
    own_service_id = os.environ.get("RAILWAY_SERVICE_ID", "").strip()
    if own_service_id:
        match = next((s for s in services if s["id"] == own_service_id), None)
        if match:
            return match
    if len(services) == 1:
        return services[0]
    raise HTTPException(
        status_code=400,
        detail="Multiple services found in this project and the panel's own service couldn't be identified automatically. Make sure you're running this panel as a Railway service inside the selected project.",
    )

@app.post("/api/railway/volume-status")
async def railway_volume_status(request: Request, _=Depends(require_auth)):
    body = await request.json()
    token = body.get("token", "").strip()
    project_id = body.get("project_id", "").strip()
    if not token or not project_id:
        raise HTTPException(status_code=400, detail="Token and project_id are required")
    service = await _railway_resolve_service(token, project_id)
    data = await _railway_graphql(token, """
        query ($id: String!) {
            project(id: $id) {
                volumes {
                    edges {
                        node {
                            id
                            name
                            volumeInstances {
                                edges { node { id mountPath state serviceId environmentId } }
                            }
                        }
                    }
                }
            }
        }
    """, {"id": project_id})
    volumes = []
    for edge in ((data.get("project") or {}).get("volumes") or {}).get("edges", []):
        node = edge["node"]
        for vi_edge in (node.get("volumeInstances") or {}).get("edges", []):
            vi = vi_edge["node"]
            if vi.get("serviceId") == service["id"]:
                volumes.append({
                    "id": node["id"],
                    "name": node.get("name", ""),
                    "path": vi.get("mountPath", ""),
                    "state": vi.get("state", ""),
                })
    has_data_volume = any(v["path"] in ("data", "/data") for v in volumes) or bool(volumes)
    return {"volumes": volumes, "has_data_volume": has_data_volume, "service_name": service.get("name", "")}

@app.post("/api/railway/create-volume")
async def railway_create_volume(request: Request, _=Depends(require_auth)):
    body = await request.json()
    token = body.get("token", "").strip()
    project_id = body.get("project_id", "").strip()
    if not token or not project_id:
        raise HTTPException(status_code=400, detail="Token and project_id are required")
    service = await _railway_resolve_service(token, project_id)
    volume_input = {"projectId": project_id, "serviceId": service["id"], "mountPath": "/data"}
    env_id = os.environ.get("RAILWAY_ENVIRONMENT_ID", "").strip()
    if env_id:
        volume_input["environmentId"] = env_id
    data = await _railway_graphql(token, """
        mutation ($input: VolumeCreateInput!) {
            volumeCreate(input: $input) { id name }
        }
    """, {"input": volume_input})
    vol = data.get("volumeCreate") or {}
    if not vol.get("id"):
        raise HTTPException(status_code=502, detail="Failed to create volume")
    return {
        "id": vol["id"],
        "name": vol.get("name", ""),
        "path": "/data",
        "state": "creating",
    }

# Karasu dashboard: only per-minute totals; no user, peer or connection IDs.
# The application runs a single event loop and one Uvicorn worker.
_dashboard_minutes = {}
_dashboard_dirty = set()
_dashboard_stop = None
_dashboard_task = None


def record_dashboard_bytes(size: int, *, download: bool):
    minute = int(time.time() // 60)
    i = 0 if download else 1
    if minute not in _dashboard_minutes:
        _dashboard_minutes[minute] = [0, 0]
    _dashboard_minutes[minute][i] += size
    _dashboard_dirty.add(minute)


def _dashboard_restore():
    conn = get_db()
    try:
        with conn:
            conn.execute('CREATE TABLE IF NOT EXISTS dashboard_minutes (minute INTEGER PRIMARY KEY, down INTEGER NOT NULL, up INTEGER NOT NULL)')
            cutoff = int(time.time() // 60) - 10079
            conn.execute('DELETE FROM dashboard_minutes WHERE minute < ?', (cutoff,))
            for m, d, u in conn.execute('SELECT minute,down,up FROM dashboard_minutes'):
                _dashboard_minutes[m] = [d, u]
    finally:
        conn.close()


def _dashboard_write(rows, cutoff):
    conn = get_db()
    try:
        with conn:
            conn.executemany('INSERT OR REPLACE INTO dashboard_minutes(minute,down,up) VALUES(?,?,?)', rows)
            if cutoff is not None:
                conn.execute('DELETE FROM dashboard_minutes WHERE minute < ?', (cutoff,))
    finally:
        conn.close()


async def _dashboard_flush():
    now = int(time.time())
    cutoff = now // 60 - 10079
    expired = [m for m in _dashboard_minutes if m < cutoff]
    for m in expired:
        del _dashboard_minutes[m]
        _dashboard_dirty.discard(m)
    if not (_dashboard_dirty or expired):
        return
    # Snapshot before yielding. New traffic in this minute marks it dirty again.
    rows = [(m, *_dashboard_minutes[m]) for m in _dashboard_dirty]
    _dashboard_dirty.clear()
    try:
        await asyncio.to_thread(_dashboard_write, rows, cutoff if expired else None)
    except sqlite3.Error as exc:
        _dashboard_dirty.update(row[0] for row in rows)
        logger.warning('Dashboard history not saved: %s', exc)


async def _dashboard_writer():
    while not _dashboard_stop.is_set():
        try:
            await asyncio.wait_for(_dashboard_stop.wait(), timeout=15)
        except asyncio.TimeoutError:
            await _dashboard_flush()


def _dashboard_window(hours):
    # UTC minute keys; today's total starts at 00:00 Tehran (UTC+03:30).
    minute = int(time.time() // 60)
    step = {1: 1, 6: 5, 24: 15, 168: 120}.get(hours, 15)
    if hours not in (1, 6, 24, 168):
        hours = 24
    start = minute + 1 - hours * 60
    midnight = (minute + 210) // 1440 * 1440 - 210
    points = [[0, 0] for _ in range(hours * 60 // step)]
    today = 0
    for m, (down, up) in _dashboard_minutes.items():
        if midnight <= m <= minute:
            today += down + up
        if start <= m <= minute:
            point = points[(m - start) // step]
            point[0] += down
            point[1] += up
    return dict(hours=hours, start=start, step=step, points=points, today=today)


@app.get("/stats")
async def get_stats(_=Depends(require_auth), window_hours: int = 24):
    async with connections_lock:
        conn_count = len(connections)
    snapshot = await online_snapshot()
    unique_uids = len(snapshot) if snapshot is not None else None
    return {
        "active_connections": conn_count,
        "online_users": unique_uids,
        "total_traffic_mb": round(stats["total_bytes"] / (1024 * 1024), 2),
        "total_requests": stats["total_requests"],
        "total_errors": stats["total_errors"],
        "uptime": uptime(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "recent_errors": list(error_logs)[-10:],
        "links_count": len(LINKS),
        "domain": get_domain(),
        **{key: value for key, value in _kr_current().items() if key in ("cpu_percent", "memory_percent")},
        "hourly_traffic": dict(hourly_traffic),
        "dashboard": _dashboard_window(window_hours),
    }

@app.post("/api/links")
async def create_link(request: Request, _=Depends(require_auth)):
    body = await request.json()
    label = (body.get("label") or "New Link").strip()[:60]
    if not re.match(r'^[a-zA-Z0-9\-_. \u0600-\u06FF\u200c\u200d\U0001F1E6-\U0001F1FF\s]+$', label, re.UNICODE,):
        raise HTTPException(status_code=400, detail="Inbound name must contain only English letters, numbers, and characters: - _ . space")
    if not label:
        raise HTTPException(status_code=400, detail="Inbound name is required")
    async with LINKS_LOCK:
        if any(v["label"] == label for v in LINKS.values()):
            raise HTTPException(status_code=400, detail="An inbound with this name already exists")
    limit_value = float(body.get("limit_value") or 0)
    limit_unit = body.get("limit_unit") or "GB"
    limit_bytes = 0 if limit_value <= 0 else parse_size_to_bytes(limit_value, limit_unit)
    max_conn = ip_slots.limit_value(body.get("max_connections"))
    days_valid = body.get("days_valid")
    expires_at: str | None = None
    if days_valid is not None:
        try:
            days_valid = int(days_valid)
            if days_valid > 0:
                expires_at = (datetime.now(timezone.utc) + timedelta(days=days_valid)).isoformat()
        except (ValueError, TypeError):
            pass

    variants = variants_from_body(body)
    # پورت همیشه 443 است؛ هر مقدار دیگه‌ای که فرانت بفرسته نادیده گرفته می‌شه
    port = DEFAULT_PORT

    uid = str(uuid.uuid4())
    external_config = (body.get("external_config") or "").strip()

    async with LINKS_LOCK:
        LINKS[uid] = {
            "label": label,
            "limit_bytes": limit_bytes,
            "used_bytes": 0,
            "max_connections": max_conn,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "active": True,
            "expires_at": expires_at,
            "variants": variants,
            "port": port,
            "external_config": external_config,
        }
    await save_db()
    
    # ⭐ پوش کردن کاربر جدید به همه نودها
    # اسم خالص رو بدون پرچم بفرست
    clean_label = re.sub(r'^[\U0001F1E6-\U0001F1FF]{2}\s+', '', label).strip()
    
    user_data_for_nodes = {
        "uuid": uid,
        "label": clean_label,
        "limit_bytes": limit_bytes,
        "used_bytes": 0,
        "expires_at": expires_at,
        "max_connections": max_conn,
        "variants": variants,
        "port": port,
    }
    asyncio.create_task(_ki_write(uid, push_user_to_all_nodes, user_data_for_nodes))
    
    return {
        "uuid": uid, "label": label, "limit_bytes": limit_bytes, "used_bytes": 0,
        "max_connections": max_conn, "active": True, "created_at": LINKS[uid]["created_at"],
        "expires_at": expires_at,
        "variants": variants, "port": port,
        "vless_links": links_for_all_variants(LINKS[uid], uid),
    }

@app.get("/api/links")
async def list_links(_=Depends(require_auth)):
    result = []
    ip_counts = await online_snapshot()
    local_counts = defaultdict(int)
    async with connections_lock:
        for connected in connections.values():
            local_counts[connected.get('uuid')] += 1
    async with LINKS_LOCK:
        items = list(LINKS.items())
    for uid, data in items:
        result.append({
            "uuid": uid,
            "label": data["label"],
            "limit_bytes": data["limit_bytes"],
            "used_bytes": data["used_bytes"],
            "max_connections": data.get("max_connections", 0),
            "active": data["active"],
            "created_at": data["created_at"],
            "expires_at": data.get("expires_at"),
            "variants": sanitize_variants(data.get("variants")),
            "port": data.get("port", DEFAULT_PORT),
            "current_connections": local_counts[uid],
            "active_ips": ip_counts.get(uid, 0) if ip_counts is not None else None,
            "external_config": data.get("external_config", ""),
            "vless_links": links_for_all_variants(data, uid),
        })
    result.sort(key=lambda x: x["created_at"], reverse=True)
    return {"links": result}

@app.patch("/api/links/{uid}")
async def toggle_link(uid: str, request: Request, _=Depends(require_auth)):
    body = await request.json()
    if 'max_connections' in body:
        body['max_connections'] = ip_slots.limit_value(body['max_connections'])
    async with LINKS_LOCK:
        if uid not in LINKS:
            raise HTTPException(status_code=404, detail="link not found")
        if "label" in body:
            raw_label = body["label"]
            new_label = raw_label.strip() if isinstance(raw_label, str) else ""
            if not (1 <= len(new_label) <= 60) or not all(
                c.isalnum() or c in "-_. \u200c\u200d" or "\U0001F1E6" <= c <= "\U0001F1FF"
                or "\u064b" <= c <= "\u065f" for c in new_label
            ) or not any(c.isalnum() or c in "-_." or "\U0001F1E6" <= c <= "\U0001F1FF" for c in new_label):
                raise HTTPException(status_code=400, detail="invalid_label")
            if any(other != uid and row["label"] == new_label for other, row in LINKS.items()):
                raise HTTPException(status_code=409, detail="duplicate_label")
        if "active" in body:
            LINKS[uid]["active"] = bool(body["active"])
        if "limit_value" in body:
            limit_value = float(body.get("limit_value") or 0)
            limit_unit = body.get("limit_unit") or "GB"
            LINKS[uid]["limit_bytes"] = 0 if limit_value <= 0 else parse_size_to_bytes(limit_value, limit_unit)
            notified_uids.discard(f"quota_{uid}")
        if "reset_usage" in body and body["reset_usage"]:
            LINKS[uid]["used_bytes"] = 0
            notified_uids.discard(f"quota_{uid}")
        if "external_config" in body:
            LINKS[uid]["external_config"] = str(body.get("external_config") or "").strip()
        if "label" in body:
            LINKS[uid]["label"] = new_label
        if "max_connections" in body:
            mc = int(body["max_connections"] or 0)
            LINKS[uid]["max_connections"] = mc if mc >= 0 else 0
        variant_keys = ("vless_enabled", "vless_transport", "vless_fingerprint", "vless_alpn",
                        "trojan_enabled", "trojan_transport", "trojan_fingerprint", "trojan_alpn")
        if any(k in body for k in variant_keys):
            LINKS[uid]["variants"] = variants_from_body(body, base=sanitize_variants(LINKS[uid].get("variants")))
        # پورت همیشه 443 است — دیگه از ورودی کاربر خونده نمی‌شه
        if set(body) != {"label"}:
            LINKS[uid]["port"] = DEFAULT_PORT
        if "days_valid" in body:
            try:
                dv = int(body["days_valid"])
                if dv > 0:
                    LINKS[uid]["expires_at"] = (datetime.now(timezone.utc) + timedelta(days=dv)).isoformat()
                else:
                    LINKS[uid]["expires_at"] = None
                notified_uids.discard(f"expiry_{uid}")
            except (ValueError, TypeError):
                pass
    await save_db()
    
    # ⭐ sync کردن تغییرات کاربر با نودها
    async with LINKS_LOCK:
        if uid in LINKS:
            user_data = _ki_payload(uid, LINKS[uid])
            asyncio.create_task(_ki_write(uid, sync_user_to_all_nodes, user_data))
    
    return {"ok": True}

@app.delete("/api/links/{uid}")
async def delete_link(uid: str, _=Depends(require_auth)):
    async with LINKS_LOCK:
        LINKS.pop(uid, None)
    await save_db()
    await close_connections_for_link(uid)
    
    # ⭐ پاک کردن مصرف نودها از cache و DB
    invalidate_node_usage_cache(uid)
    conn = get_db()
    try:
        conn.execute("DELETE FROM node_usage WHERE uuid = ?", (uid,))
        conn.commit()
        logger.info(f"[CLEANUP] Deleted node_usage rows for {uid[:8]}")
    except Exception as e:
        logger.warning(f"[CLEANUP] Failed to delete node_usage for {uid[:8]}: {e}")
    finally:
        conn.close()
    
    # ⭐ حذف کاربر از همه نودها
    asyncio.create_task(_ki_write(uid, delete_user_from_all_nodes, uid))
    
    return {"ok": True}

@app.get("/api/addresses")
async def list_addresses(_=Depends(require_auth)):
    async with CUSTOM_ADDRESSES_LOCK:
        return {"addresses": list(CUSTOM_ADDRESSES)}

@app.post("/api/addresses")
async def add_address(request: Request, _=Depends(require_auth)):
    body = await request.json()
    address = (body.get("address") or "").strip()
    if not address:
        raise HTTPException(status_code=400, detail="Address is required")
    if not re.match(r'^[a-zA-Z0-9\-_. ]+$', address):
        raise HTTPException(status_code=400, detail="Address must contain only English letters, numbers, and characters: - _ .")
    async with CUSTOM_ADDRESSES_LOCK:
        if address in CUSTOM_ADDRESSES:
            raise HTTPException(status_code=400, detail="Address already exists")
        CUSTOM_ADDRESSES.append(address)
    await save_db()
    return {"ok": True, "addresses": list(CUSTOM_ADDRESSES)}

@app.delete("/api/addresses")
async def delete_all_addresses(_=Depends(require_auth)):
    async with CUSTOM_ADDRESSES_LOCK:
        CUSTOM_ADDRESSES.clear()
    await save_db()
    return {"ok": True, "addresses": list(CUSTOM_ADDRESSES)}

@app.delete("/api/addresses/{index}")
async def delete_address(index: int, _=Depends(require_auth)):
    async with CUSTOM_ADDRESSES_LOCK:
        if 0 <= index < len(CUSTOM_ADDRESSES):
            CUSTOM_ADDRESSES.pop(index)
        else:
            raise HTTPException(status_code=404, detail="Address not found")
    await save_db()
    return {"ok": True, "addresses": list(CUSTOM_ADDRESSES)}

# فایل‌های آماده‌ی IP که کنار main.py قرار می‌گیرن و با یک کلیک، همه‌شون یکجا
# (بدون رفت‌وبرگشت جدا برای هر آی‌پی) به لیست Clean IP اضافه می‌شن.
IP_IMPORT_FILES = {
    "railway": "railway_ips.txt",
}

def _parse_ip_file(path: str) -> list[str]:
    if not os.path.isfile(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if re.match(r'^[a-zA-Z0-9\-_.:/ ]+$', line):
                out.append(line)
    return out

@app.post("/api/addresses/import/{source}")
async def import_addresses(source: str, _=Depends(require_auth)):
    """همه‌ی آی‌پی‌های داخل railway_ips.txt رو یکجا (بدون تاخیر
    برای هرکدوم جدا) به لیست Clean IP اضافه می‌کنه."""
    filename = IP_IMPORT_FILES.get(source)
    if not filename:
        raise HTTPException(status_code=404, detail="unknown import source")
    file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), filename)
    ips = _parse_ip_file(file_path)
    if not ips:
        raise HTTPException(status_code=404, detail=f"{filename} not found or empty next to main.py")
    added = 0
    async with CUSTOM_ADDRESSES_LOCK:
        existing = set(CUSTOM_ADDRESSES)
        for ip in ips:
            if ip not in existing:
                CUSTOM_ADDRESSES.append(ip)
                existing.add(ip)
                added += 1
    await save_db()
    return {"ok": True, "added": added, "total_in_file": len(ips), "addresses": list(CUSTOM_ADDRESSES)}

# ── Notifications API ────────────────────────────────────────────────────

@app.get("/api/notifications")
async def api_get_notifications(_=Depends(require_auth)):
    return {"notifications": await get_notifications()}

@app.get("/api/notifications/count")
async def api_notification_count(_=Depends(require_auth)):
    return {"count": await get_unread_notification_count()}

@app.post("/api/notifications/{nid}/seen")
async def api_mark_seen(nid: int, _=Depends(require_auth)):
    conn = get_db()
    try:
        conn.execute("UPDATE notifications SET seen = 1 WHERE id = ?", (nid,))
        conn.commit()
    finally:
        conn.close()
    return {"ok": True}

@app.post("/api/notifications/seen-all")
async def api_mark_all_seen(_=Depends(require_auth)):
    conn = get_db()
    try:
        conn.execute("UPDATE notifications SET seen = 1 WHERE seen = 0")
        conn.commit()
    finally:
        conn.close()
    return {"ok": True}

@app.delete("/api/notifications")
async def api_clear_notifications(_=Depends(require_auth)):
    conn = get_db()
    try:
        conn.execute("DELETE FROM notifications")
        conn.commit()
    finally:
        conn.close()
    return {"ok": True}

@app.websocket("/ws/live-logs")
async def ws_live_logs(websocket: WebSocket, token: str | None = None):
    await websocket.accept()
    if not token or not await is_valid_session(token):
        await websocket.close(code=1008, reason="Unauthorized")
        return
    for item in list(log_queue):
        await websocket.send_text(item)
    last_idx = len(log_queue)
    try:
        while True:
            await asyncio.sleep(0.5)
            curr = list(log_queue)
            if len(curr) > last_idx and not await is_valid_session(token):
                await websocket.close(code=1008, reason="Login required")
                return
            if len(curr) > last_idx:
                for idx in range(last_idx, len(curr)):
                    await websocket.send_text(curr[idx])
                last_idx = len(curr)
            elif len(curr) < last_idx:
                last_idx = len(curr)
    except WebSocketDisconnect:
        pass
    except Exception:
        pass

def _fmt_bytes(b: int) -> str:
    if b >= 1_073_741_824: return f"{b / 1_073_741_824:.1f}GB"
    if b >= 1_048_576: return f"{b / 1_048_576:.1f}MB"
    return f"{b / 1024:.1f}KB"

def _expiry_pct(secs_left, total_days=30):
    """درصد زمان باقی‌مانده برای پر کردن نوار زمان."""
    if secs_left is None:
        return 100.0
    if secs_left <= 0:
        return 0.0
    total_secs = total_days * 86400
    return min((secs_left / total_secs) * 100, 100.0)


async def generate_landing_page(link: dict, uid: str, addresses: list[str]) -> str:
    used = await get_total_usage(uid)
    limit = link["limit_bytes"]
    expires_at_str = link.get("expires_at")

    usage_str = f"{_fmt_bytes(used)} / Unlimited" if limit == 0 else f"{_fmt_bytes(used)} / {_fmt_bytes(limit)}"
    pct = round((used / limit) * 100, 1) if limit > 0 else 0
    rem = limit - used if limit > 0 else -1
    rem_str = _fmt_bytes(rem) if rem >= 0 else "Unlimited"

    secs_left = seconds_until_expiry(expires_at_str)
    if secs_left is None:
        expiry_str = "بی‌نهایت"
        expiry_days = None
    elif secs_left == 0:
        expiry_str = "منقضی شده"
        expiry_days = 0
    else:
        days = secs_left // 86400
        hours = (secs_left % 86400) // 3600
        expiry_str = f"{days}d {hours}h"
        expiry_days = days

    # Parse expiry date string for display
    expiry_date_str = ""
    if expires_at_str:
        exp_dt = parse_expires_at(expires_at_str)
        if exp_dt:
            expiry_date_str = exp_dt.strftime("%d %b %Y").upper()

    # ═══ ساخت HTML پرچم‌ها (Master + Slave) ═══
    flags_html = ""
    seen_codes = set()

    # ۱) پرچم پنل Master (همیشه)
    try:
        master_cc = (CONFIG.get("panel_country") or "").lower().strip()
        if master_cc and len(master_cc) == 2 and master_cc != "xx":
            flag_img_url = f"https://flagcdn.com/w40/{master_cc}.png"
            flags_html += f'<div class="flag-item" title="Master"><img src="{flag_img_url}" alt="{master_cc.upper()}" loading="lazy"></div>'
            seen_codes.add(master_cc)
    except Exception as _e:
        logger.warning(f"[LANDING] failed to build master flag: {_e}")

    # ۲) پرچم نودهای Slave (فقط اون‌هایی که آدرس دارن و تکراری نیستن)
    try:
        all_nodes = get_all_nodes()
        for n in all_nodes:
            if not n.get("address"):
                continue
            cc = (n.get("country_code") or "").lower().strip()
            if not cc or cc == "xx" or len(cc) != 2:
                continue
            if cc in seen_codes:
                continue
            flag_img_url = f"https://flagcdn.com/w40/{cc}.png"
            flags_html += f'<div class="flag-item"><img src="{flag_img_url}" alt="{cc.upper()}" loading="lazy"></div>'
            seen_codes.add(cc)
    except Exception as _e:
        logger.warning(f"[LANDING] failed to build node flags: {_e}")

    if not flags_html:
        flags_html = '<div class="flags-empty">پرچمی تنظیم نشده</div>'
        
    configs = links_for_all_variants(link, uid)
    for addr in addresses:
        configs.extend(links_for_all_variants(link, uid, address=addr))
        
    # ⭐ کانفیگ‌های نودها (فقط online ها)
    for slot in range(1, MAX_NODES + 1):
        node = get_node_by_slot(slot)
        if node and node.get("address") and node.get("status") == "online":
            try:
                from nodes import get_config_from_node
                node_config = await get_config_from_node(slot, uid)
                if node_config:
                    configs.append(node_config)
            except Exception as e:
                logger.warning(f"[LANDING] Failed to get config from node slot {slot}: {e}")
                
    external = (link.get("external_config") or "").strip()
    if external:
        for line in external.split("\n"):
            line = line.strip()
            if line and (line.startswith("vless://") or line.startswith("trojan://")):
                configs.append(line)
    # Sub URL for QR
    sub_url = f"https://{get_domain()}/sub/{uid}"
    configs_json = json.dumps(configs)

    is_active = link["active"]
    status_text = "فعال" if is_active else "غیرفعال"
    
    # Color based on usage percentage
    if pct >= 90:
        ring_color1 = "#f87171"
        ring_color2 = "#ef4444"
    elif pct >= 70:
        ring_color1 = "#fbbf24"
        ring_color2 = "#f59e0b"
    else:
        ring_color1 = "#3b82f6"
        ring_color2 = "#60a5fa"

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>エムエムディー - {link['label']}</title>
    <link href="https://fonts.googleapis.com/css2?family=Vazirmatn:wght@300;400;500;600;700;800;900&family=Inter:wght@300;400;500;600;700;800;900&display=swap" rel="stylesheet">
    <style>
        *{{margin:0;padding:0;box-sizing:border-box}}
        :root{{
            --gold:#3b82f6;--gold2:#60a5fa;--gold3:#2563eb;
            --gold-dim:rgba(59,130,246,0.15);--gold-glow:0 0 24px rgba(59,130,246,0.3);
            --bg:#060b16;--bg2:#0a1220;--bg3:#111b2e;
            --surface:rgba(15,25,45,0.55);--surface2:rgba(20,35,60,0.45);
            --border:rgba(96,165,250,0.18);--border2:rgba(96,165,250,0.35);
            --text:rgba(255,255,255,0.94);--text2:rgba(147,197,253,0.85);--text3:rgba(255,255,255,0.45);
            --green:#4ade80;--red:#f87171;--yellow:#fbbf24;
        }}
        html,body{{height:100%;background:var(--bg);font-family:'Vazirmatn','Inter',sans-serif;color:var(--text)}}
        body{{padding:0;display:flex;flex-direction:column;align-items:center;min-height:100vh;overflow-x:hidden}}

        /* Glass orbs background */
        .bg-glow{{position:fixed;inset:0;z-index:0;pointer-events:none;overflow:hidden;
            background:
              radial-gradient(ellipse 80% 60% at 10% 20%,rgba(37,99,235,0.35),transparent 50%),
              radial-gradient(ellipse 60% 50% at 90% 10%,rgba(59,130,246,0.25),transparent 45%),
              radial-gradient(ellipse 70% 55% at 70% 85%,rgba(29,78,216,0.3),transparent 50%),
              radial-gradient(ellipse 50% 40% at 20% 80%,rgba(96,165,250,0.15),transparent 45%),
              linear-gradient(160deg,#060b16 0%,#0a1628 40%,#0c1a30 100%);}}
        .bg-glow::before{{content:"";position:absolute;width:420px;height:420px;border-radius:50%;
            top:-80px;left:-60px;background:radial-gradient(circle,rgba(59,130,246,0.4),transparent 70%);
            filter:blur(40px);animation:orbFloat 12s ease-in-out infinite;}}
        .bg-glow::after{{content:"";position:absolute;width:360px;height:360px;border-radius:50%;
            bottom:-40px;right:-40px;background:radial-gradient(circle,rgba(37,99,235,0.35),transparent 70%);
            filter:blur(50px);animation:orbFloat 15s ease-in-out infinite reverse;}}
        @keyframes orbFloat{{
            0%,100%{{transform:translate(0,0) scale(1)}}
            50%{{transform:translate(30px,20px) scale(1.08)}}
        }}
        .grid-bg{{position:fixed;inset:0;z-index:0;pointer-events:none;opacity:0.4;
            background-image:linear-gradient(rgba(96,165,250,0.04) 1px,transparent 1px),
                             linear-gradient(90deg,rgba(96,165,250,0.04) 1px,transparent 1px);
            background-size:48px 48px;}}
        .shooting-stars{{display:none}}
        .starfield{{position:fixed;inset:0;z-index:0;pointer-events:none;overflow:hidden}}
        .starfield .s{{position:absolute;border-radius:50%;
            background:radial-gradient(circle,rgba(147,197,253,0.9),rgba(59,130,246,0.3) 40%,transparent 70%);
            animation-name:orbPulse;animation-timing-function:ease-in-out;animation-iteration-count:infinite}}
        @keyframes orbPulse{{0%,100%{{opacity:.25;transform:scale(1)}}50%{{opacity:.7;transform:scale(1.15)}}}}
        /* Blue orbs - gently floating & pulsing in subscription page */
        .blue-orb{{
            position:fixed;border-radius:50%;pointer-events:none;z-index:0;
            background:radial-gradient(circle,rgba(59,130,246,0.55),rgba(37,99,235,0.22) 45%,transparent 72%);
            filter:blur(40px);
            opacity:0.5;
        }}
        .orb-1{{
            width:300px;height:300px;top:-70px;left:-80px;
            animation:orbFloat1 22s ease-in-out infinite, orbPulse1 8s ease-in-out infinite;
        }}
        .orb-2{{
            width:240px;height:240px;top:35%;right:-70px;
            animation:orbFloat2 26s ease-in-out infinite, orbPulse2 10s ease-in-out infinite;
        }}
        .orb-3{{
            width:260px;height:260px;bottom:-80px;left:25%;
            animation:orbFloat3 24s ease-in-out infinite, orbPulse3 9s ease-in-out infinite;
        }}
        .orb-4{{
            width:200px;height:200px;top:15%;left:15%;
            animation:orbFloat4 28s ease-in-out infinite, orbPulse4 11s ease-in-out infinite;
        }}
        @keyframes orbFloat1{{
            0%,100%{{transform:translate(0,0) scale(1)}}
            50%{{transform:translate(15px,10px) scale(1.03)}}
        }}
        @keyframes orbFloat2{{
            0%,100%{{transform:translate(0,0) scale(1)}}
            50%{{transform:translate(-18px,-12px) scale(1.04)}}
        }}
        @keyframes orbFloat3{{
            0%,100%{{transform:translate(0,0) scale(1)}}
            50%{{transform:translate(20px,-15px) scale(1.03)}}
        }}
        @keyframes orbFloat4{{
            0%,100%{{transform:translate(0,0) scale(1)}}
            50%{{transform:translate(-12px,18px) scale(1.05)}}
        }}
        @keyframes orbPulse1{{
            0%,100%{{opacity:0.45}}
            50%{{opacity:0.75}}
        }}
        @keyframes orbPulse2{{
            0%,100%{{opacity:0.55}}
            50%{{opacity:0.30}}
        }}
        @keyframes orbPulse3{{
            0%,100%{{opacity:0.40}}
            50%{{opacity:0.70}}
        }}
        @keyframes orbPulse4{{
            0%,100%{{opacity:0.50}}
            50%{{opacity:0.25}}
        }}
        @media (prefers-reduced-motion: reduce){{
            .bg-glow::before,.bg-glow::after{{animation:none}}
            .starfield .s{{animation:none;opacity:.4}}
        }}


        .container{{width:100%;max-width:420px;padding:20px 16px 40px;position:relative;z-index:1}}

        /* Header */
        .header{{text-align:center;padding:24px 0 20px}}
        .header-logo{{display:inline-flex;align-items:center;gap:10px;margin-bottom:8px}}
        .header-title{{font-size:22px;font-weight:900;letter-spacing:3px;
            background:linear-gradient(135deg,#fff,var(--gold));
            -webkit-background-clip:text;-webkit-text-fill-color:transparent}}
        .header-sub{{font-size:11px;color:var(--text3);letter-spacing:2px;text-transform:uppercase}}

    /* Usage card (new) */
    .ring-card{{
      background:rgba(15,30,55,0.5);border:1px solid rgba(96,165,250,0.22);border-radius:20px;
      padding:20px 18px;margin-bottom:14px;
      backdrop-filter:blur(20px);-webkit-backdrop-filter:blur(20px);
      box-shadow:0 8px 32px rgba(0,0,0,0.35),inset 0 1px 0 rgba(255,255,255,0.06);
      display:flex;flex-direction:column;gap:12px}}
    .usage-inner-box{{
      background:rgba(15,25,45,0.55);border:1px solid rgba(96,165,250,0.15);
      border-radius:14px;padding:14px 16px;
      transition:border-color .2s,background .2s}}
    .usage-inner-box:hover{{
      border-color:rgba(96,165,250,0.35);background:rgba(20,35,60,0.6)}}
    .usage-inner-head{{
      display:flex;align-items:center;justify-content:space-between;
      margin-bottom:10px}}
    .usage-inner-title{{
      font-size:12px;font-weight:700;color:rgba(147,197,253,0.9);letter-spacing:.3px}}
    .usage-inner-icon{{font-size:16px;opacity:.9}}
    .usage-inner-val{{
      display:flex;align-items:baseline;gap:6px;
      margin-bottom:10px;min-height:24px}}
    .usage-num{{
      font-size:19px;font-weight:800;color:#fff;letter-spacing:-.3px}}
    .usage-sep{{
      font-size:14px;color:rgba(255,255,255,0.35);font-weight:400}}
    .usage-lim{{
      font-size:14px;color:rgba(147,197,253,0.85);font-weight:600}}
    .usage-bar{{
      height:8px;background:rgba(96,165,250,0.12);
      border-radius:4px;overflow:hidden;margin-bottom:8px}}
    .usage-bar-fill{{
      height:100%;border-radius:4px;
      transition:width .6s ease,background .4s ease,box-shadow .4s ease}}
    .usage-bar-time{{
      background:linear-gradient(90deg,#a855f7,#c084fc);
      box-shadow:0 0 4px #a855f7,0 0 10px #a855f7,0 0 20px #a855f799,0 0 35px #a855f755}}
    .usage-inner-foot{{
      display:flex;align-items:center;justify-content:space-between;
      font-size:10.5px;color:rgba(255,255,255,0.45);font-weight:500}}
      
        /* QR card */
        .qr-card{{background:rgba(15,30,55,0.45);border:1px solid rgba(96,165,250,0.2);border-radius:20px;
            padding:24px;margin-bottom:14px;text-align:center;
            backdrop-filter:blur(20px);-webkit-backdrop-filter:blur(20px);
            box-shadow:0 8px 32px rgba(0,0,0,0.35),inset 0 1px 0 rgba(255,255,255,0.06)}}
            .sub-link-row{{
            display:flex;flex-direction:column;gap:8px;
            padding:12px 0;border-bottom:1px solid rgba(96,165,250,0.1)}}
           .sub-link-row:last-child{{border-bottom:none;padding-bottom:0}}
           .sub-link-row:first-child{{padding-top:0}}    
    .flags-display{{
      display:flex;flex-wrap:wrap;gap:8px;justify-content:center;
      padding:6px 0}}
    .flag-item{{
      background:rgba(96,165,250,0.08);
      border:1px solid rgba(96,165,250,0.18);
      border-radius:8px;
      padding:5px;
      display:flex;align-items:center;justify-content:center;
      transition:all .2s}}
    .flag-item:hover{{
      background:rgba(96,165,250,0.15);
      border-color:rgba(96,165,250,0.4);
      transform:translateY(-2px)}}
    .flag-item img{{
      width:34px;height:auto;border-radius:4px;display:block}}
    .flags-empty{{
      font-size:12px;color:rgba(255,255,255,0.45);
      padding:8px;text-align:center;width:100%}}           
        .qr-wrap{{background:#fff;border-radius:12px;padding:12px;display:inline-block;
            box-shadow:0 0 24px rgba(59,130,246,0.2);margin-bottom:14px}}
        .qr-wrap img{{width:180px;height:180px;display:block;border-radius:4px}}
        .qr-label{{font-size:9px;letter-spacing:2px;color:var(--text3);text-transform:uppercase;margin-bottom:4px}}
        .sub-link-display{{font-size:11px;color:var(--gold);font-weight:600;
            background:var(--gold-dim);border:1px solid var(--border);border-radius:8px;
            padding:8px 12px;word-break:break-all;cursor:pointer;transition:all .2s}}
        .sub-link-display:hover{{background:rgba(59,130,246,0.15);border-color:var(--border2)}}
        .copy-sub-btn{{display:flex;align-items:center;justify-content:center;gap:8px;width:100%;
            padding:12px;border-radius:10px;margin-top:10px;cursor:pointer;border:none;font-family:inherit;
            font-size:14px;font-weight:700;
            background:linear-gradient(135deg,var(--gold),var(--gold2));color:#fff;
            box-shadow:0 0 20px rgba(59,130,246,0.25);transition:all .2s}}
        .copy-sub-btn:hover{{filter:brightness(1.1);box-shadow:0 0 30px rgba(59,130,246,0.4)}}

        /* Platform chips */
        .section-label{{font-size:9px;font-weight:800;letter-spacing:2px;color:var(--text3);
            text-transform:uppercase;margin:20px 0 10px}}
        .platform-chips{{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:14px}}
        .chip{{padding:7px 14px;border-radius:20px;border:1px solid var(--border);
            background:var(--surface2);color:var(--text3);font-size:11px;font-weight:600;
            cursor:pointer;transition:all .2s;display:flex;align-items:center;gap:5px}}
        .chip:hover,.chip.active{{background:var(--gold-dim);border-color:var(--border2);color:var(--gold)}}

        /* App cards */
.apps-grid{{display:none;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:14px;animation:pgIn .3s ease}}
.apps-grid.show{{display:grid}}
    .app-card{{background:var(--surface2);border:1px solid var(--border);border-radius:14px;
        padding:14px;transition:all .2s;display:flex;flex-direction:column;gap:10px}}
    .app-card:hover{{border-color:var(--border2);background:rgba(13,22,38,0.98);
        box-shadow:0 0 16px rgba(59,130,246,0.1);transform:translateY(-2px)}}
    .app-card-head{{display:flex;align-items:center;gap:10px;cursor:pointer}}
    .app-card-actions{{display:flex;gap:6px}}
    .app-btn{{flex:1;padding:8px 10px;border-radius:8px;font-size:11px;font-weight:700;
        text-align:center;text-decoration:none;cursor:pointer;border:none;font-family:inherit;transition:all .2s}}
    .app-btn-dl{{background:var(--gold-dim);color:var(--gold);border:1px solid var(--border)}}
    .app-btn-dl:hover{{background:rgba(59,130,246,0.2)}}
    .app-btn-connect{{background:var(--green-dim);color:var(--green);border:1px solid rgba(74,222,128,0.2)}}
    .app-btn-connect:hover{{background:rgba(74,222,128,0.2)}}
        .app-icon{{width:36px;height:36px;border-radius:8px;margin-bottom:8px;
            display:flex;align-items:center;justify-content:center;font-size:20px}}
        .app-name{{font-size:13px;font-weight:700;color:var(--text);margin-bottom:2px}}
        .app-action{{font-size:10.5px;color:var(--text3)}}

        /* Config list */
        .configs-card{{background:rgba(15,30,55,0.45);border:1px solid rgba(96,165,250,0.2);border-radius:20px;
            padding:18px;margin-bottom:14px;backdrop-filter:blur(20px);-webkit-backdrop-filter:blur(20px);
            box-shadow:0 8px 32px rgba(0,0,0,0.3),inset 0 1px 0 rgba(255,255,255,0.05)}}
        .configs-header{{display:flex;align-items:center;justify-content:space-between;margin-bottom:14px}}
        .configs-title{{font-size:12px;font-weight:700;color:var(--text);letter-spacing:.5px}}
        .configs-count{{font-size:10px;color:var(--text3);background:var(--gold-dim);
            border:1px solid var(--border);border-radius:6px;padding:2px 8px}}
        .config-item{{display:flex;align-items:center;justify-content:space-between;
            background:rgba(59,130,246,0.04);border:1px solid rgba(59,130,246,0.08);
            border-radius:10px;padding:11px 12px;margin-bottom:8px;gap:8px}}
        .config-icon{{width:32px;height:32px;border-radius:8px;background:var(--gold-dim);
            display:flex;align-items:center;justify-content:center;flex-shrink:0;font-size:14px}}
        .config-info{{flex:1;min-width:0}}
        .config-name{{font-size:12.5px;font-weight:600;color:var(--text);
            overflow:hidden;text-overflow:ellipsis;white-space:nowrap}}
        .config-type{{font-size:10px;color:var(--text3);margin-top:1px}}
        .ping-badge{{margin-left:8px;font-weight:700}}
        .config-actions{{display:flex;gap:5px;flex-shrink:0}}
        .btn-copy{{padding:5px 10px;border-radius:7px;border:1px solid rgba(59,130,246,0.2);
            background:var(--gold-dim);color:var(--gold);font-size:10.5px;font-weight:700;
            cursor:pointer;transition:all .2s;font-family:inherit}}
        .btn-copy:hover{{background:rgba(59,130,246,0.2)}}
        .btn-qr{{padding:5px 10px;border-radius:7px;border:1px solid rgba(167,139,250,0.2);
            background:rgba(167,139,250,0.08);color:#a78bfa;font-size:10.5px;font-weight:700;
            cursor:pointer;transition:all .2s;font-family:inherit}}
        .btn-qr:hover{{background:rgba(167,139,250,0.15)}}

        /* Ping all btn */
        .ping-btn{{width:100%;padding:14px;border-radius:12px;border:1px solid rgba(74,222,128,0.2);
            background:rgba(74,222,128,0.08);color:var(--green);font-size:14px;font-weight:700;
            cursor:pointer;display:flex;align-items:center;justify-content:center;gap:8px;
            font-family:inherit;transition:all .2s;margin-bottom:14px}}
        .ping-btn:hover{{background:rgba(74,222,128,0.15);box-shadow:0 0 20px rgba(74,222,128,0.1)}}
        .ping-btn:disabled{{opacity:0.6;cursor:wait}}

        /* QR modal */
        .mo{{position:fixed;inset:0;background:rgba(0,0,0,0.8);z-index:200;display:none;
            align-items:center;justify-content:center;backdrop-filter:blur(8px)}}
        .mo.show{{display:flex}}
        .mo-box{{background:var(--surface2);border:1px solid var(--border2);border-radius:20px;
            padding:24px;width:90%;max-width:300px;text-align:center;position:relative;
            box-shadow:var(--gold-glow)}}
        .mo-box img{{max-width:200px;border-radius:8px;border:3px solid var(--border);margin:12px 0}}
        .mo-close{{position:absolute;top:12px;right:12px;background:var(--surface2);
            border:1px solid var(--border);color:var(--text3);width:28px;height:28px;
            border-radius:6px;cursor:pointer;display:flex;align-items:center;justify-content:center;font-size:14px}}
        .mo-title{{font-size:12px;font-weight:700;color:var(--gold);letter-spacing:1px;margin-bottom:4px}}

        /* Toast */
        .toast{{position:fixed;bottom:20px;left:50%;transform:translateX(-50%) translateY(16px);
            background:var(--bg2);color:var(--gold);border:1px solid var(--border2);
            border-radius:10px;padding:10px 18px;font-size:13px;font-weight:600;
            opacity:0;transition:all .3s;z-index:999;backdrop-filter:blur(20px);
            box-shadow:var(--gold-glow)}}
        .toast.show{{opacity:1;transform:translateX(-50%) translateY(0)}}

        /* footer links */
        .footer-links{{display:flex;justify-content:center;gap:16px;padding:20px 0 10px}}
        .footer-link{{display:flex;align-items:center;gap:5px;color:var(--text3);
            font-size:11px;font-weight:600;text-decoration:none;transition:color .2s}}
        .footer-link:hover{{color:var(--gold)}}
    </style>
</head>
<body>
<div class="bg-glow"></div>
<div class="grid-bg"></div>
<div class="starfield" id="starfield"></div>
<div class="shooting-stars"><span class="star"></span><span class="star"></span><span class="star"></span><span class="star"></span><span class="star"></span></div>
<div class="blue-orb orb-1"></div>
<div class="blue-orb orb-2"></div>
<div class="blue-orb orb-3"></div>
<div class="blue-orb orb-4"></div>
<div class="toast" id="toast"></div>

<div class="container">

    <!-- Header -->
    <div class="header">
        <div class="header-logo">
            <span class="header-title">エムエムディー</span>
        </div>
        <div class="header-sub">{link['label']} · وضعیت اتصال</div>
    </div>

    <!-- Usage & Time Card -->
    <div class="ring-card">
        <!-- حجم مصرفی -->
        <div class="usage-inner-box">
            <div class="usage-inner-head">
                <span class="usage-inner-title">حجم مصرفی</span>
 
            </div>
            <div class="usage-inner-val">
                <span class="usage-num">{_fmt_bytes(used) if used > 0 else '0 MB'}</span>
                <span class="usage-sep">/</span>
                <span class="usage-lim">{_fmt_bytes(limit) if limit > 0 else 'نامحدود'}</span>
            </div>
            <div class="usage-bar">
                <div class="usage-bar-fill" style="width:{min(pct, 100):.1f}%;background:linear-gradient(90deg,{'#22c55e,#4ade80' if pct < 70 else ('#facc15,#fde047' if pct < 90 else '#ef4444,#f87171')});box-shadow:0 0 4px {'#22c55e' if pct < 70 else ('#facc15' if pct < 90 else '#ef4444')},0 0 10px {'#22c55e' if pct < 70 else ('#facc15' if pct < 90 else '#ef4444')},0 0 20px {'#22c55e' if pct < 70 else ('#facc15' if pct < 90 else '#ef4444')}99,0 0 35px {'#22c55e' if pct < 70 else ('#facc15' if pct < 90 else '#ef4444')}55"></div>
            </div>
            <div class="usage-inner-foot">
                <span>{rem_str if limit > 0 else 'نامحدود'}</span>
                <span>{_fmt_bytes(limit) if limit > 0 else 'نامحدود'}</span>
            </div>
        </div>

        <!-- زمان باقی‌مانده -->
        <div class="usage-inner-box">
            <div class="usage-inner-head">
                <span class="usage-inner-title">زمان باقی‌مانده</span>
  
            </div>
            <div class="usage-inner-val">
                <span class="usage-num">{expiry_str if expiry_str != '∞' else 'نامحدود'}</span>
            </div>
            <div class="usage-bar">
                <div class="usage-bar-fill usage-bar-time" style="width:{_expiry_pct(secs_left):.1f}%"></div>
            </div>
            <div class="usage-inner-foot">
                <span>{expiry_date_str if expiry_date_str else 'نامحدود'}</span>
                <span>{'منقضی شده' if secs_left == 0 else ('نامحدود' if secs_left is None else 'فعال')}</span>
            </div>
        </div>
    </div>

    <!-- Subscription Links Card -->
    <div class="qr-card">
        <!-- باکس اول: لینک اشتراک اصلی -->
        <div class="sub-link-row">
            <div class="flags-display">{flags_html}</div>
            <button class="copy-sub-btn" onclick="copyAllConfigs()">
                <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 01-2-2V4a2 2 0 012-2h9a2 2 0 012 2v1"/></svg>
                کپی همه کانفیگ‌ها
            </button>
        </div>

        <!-- باکس دوم: لینک اشتراک (تکراری - بعداً عوض می‌شه) -->
        <div class="sub-link-row">
            <div class="sub-link-display" onclick="copySub()">{get_domain()}/sub/{uid}</div>
            <button class="copy-sub-btn" onclick="copySub()">
                <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 01-2-2V4a2 2 0 012-2h9a2 2 0 012 2v1"/></svg>
                کپی لینک اشتراک
            </button>
        </div>
    </div>

    <!-- Easy Import Section -->
    <div class="section-label">نصب برنامه</div>
    <div class="platform-chips" id="platform-chips">
        <div class="chip" onclick="setPlatform('Android',this)"><svg width="15" height="15" viewBox="0 0 24 24" fill="currentColor" fill-rule="evenodd" style="vertical-align:-2px;margin-right:3px"><path d="M7.2 8h9.6a5 5 0 0 0-2-3.5l1-1.7a.35.35 0 0 0-.6-.35l-1.05 1.8A5.6 5.6 0 0 0 12 3.7c-.78 0-1.5.15-2.15.4L8.8 2.3a.35.35 0 0 0-.6.35l1 1.7A5 5 0 0 0 7.2 8zm2.55-1.6a.8.8 0 1 1 0-1.6.8.8 0 0 1 0 1.6zm4.5 0a.8.8 0 1 1 0-1.6.8.8 0 0 1 0 1.6zM6.5 9.2h11v8.3a1 1 0 0 1-1 1h-1.2v2.8a1.3 1.3 0 0 1-2.6 0v-2.8h-1.4v2.8a1.3 1.3 0 0 1-2.6 0v-2.8H7.5a1 1 0 0 1-1-1V9.2zM4 9.2a1.3 1.3 0 0 1 1.3 1.3v4.8a1.3 1.3 0 0 1-2.6 0v-4.8A1.3 1.3 0 0 1 4 9.2zm16 0a1.3 1.3 0 0 1 1.3 1.3v4.8a1.3 1.3 0 0 1-2.6 0v-4.8A1.3 1.3 0 0 1 20 9.2z"/></svg> Android</div>
        <div class="chip" onclick="setPlatform('iOS',this)"><svg width="12" height="15" viewBox="0 0 384 512" fill="currentColor" style="vertical-align:-2px;margin-right:3px"><path d="M318.7 268.7c-.2-36.7 16.4-64.4 50-84.8-18.8-26.9-47.2-41.7-84.7-44.6-35.5-2.8-74.3 20.7-88.5 20.7-15 0-49.4-19.7-76.4-19.7C63.3 141.2 4 184.8 4 273.5q0 39.3 14.4 81.2c12.8 36.7 59 126.7 107.2 125.2 25.2-.6 43-17.9 75.8-17.9 31.8 0 48.3 17.9 76.4 17.9 48.6-.7 90.4-82.5 102.6-119.3-65.2-30.7-61.7-90-61.7-91.9zm-56.6-164.2c27.3-32.4 24.8-61.9 24-72.5-24.1 1.4-52 16.4-67.9 34.9-17.5 19.8-27.8 44.3-25.6 71.9 26.1 2 49.9-11.4 69.5-34.3z"/></svg> iOS</div>
        <div class="chip" onclick="setPlatform('Windows',this)"><svg width="14" height="14" viewBox="0 0 448 512" fill="currentColor" style="vertical-align:-2px;margin-right:3px"><path d="M0 93.7l183.6-25.3v177.4H0V93.7zm0 324.6l183.6 25.3V268.4H0v149.9zm203.8 28L448 480V268.4H203.8v177.9zm0-380.6v180.1H448V32L203.8 65.7z"/></svg> Windows</div>
</div>

    <div id="apps-container" class="apps-grid"></div>

    <!-- Configs -->
    <div class="configs-card">
        <div class="configs-header">
            <div class="configs-title">کانفیگ‌ها</div>
            <div class="configs-count" id="configs-count">0 configs</div>
        </div>
        <div id="config-list"></div>
    </div>



</div>

<!-- QR Modal -->
<div class="mo" id="qr-modal" onclick="if(event.target===this)this.classList.remove('show')">
    <div class="mo-box">
        <button class="mo-close" onclick="document.getElementById('qr-modal').classList.remove('show')">✕</button>
        <div class="mo-title">QR CODE</div>
        <img id="qr-modal-img" src="" alt="QR">
        <div id="qr-modal-name" style="font-size:11px;color:rgba(255,255,255,0.4);margin-bottom:8px"></div>
        <button onclick="downloadQR()" style="width:100%;padding:10px;border-radius:8px;background:linear-gradient(135deg,#3b82f6,#60a5fa);border:none;color:#000;font-weight:700;font-size:13px;cursor:pointer;font-family:inherit">Download QR</button>
    </div>
</div>

<script>
    const configs = {configs_json};
    const subUrl = "https://{get_domain()}/sub/{uid}";
    (function(){{
        var sf=document.getElementById('starfield');
        if(!sf)return;
        var n=window.innerWidth<600?70:130;
        var h='';
        for(var i=0;i<n;i++){{
            var sz=(Math.random()*2.5+1).toFixed(2);
            h+='<span class="s" style="width:'+sz+'px;height:'+sz+'px;top:'+(Math.random()*100).toFixed(2)+'%;left:'+(Math.random()*100).toFixed(2)+'%;animation-duration:'+(Math.random()*3+1.8).toFixed(2)+'s;animation-delay:'+(Math.random()*4).toFixed(2)+'s;opacity:'+(Math.random()*0.5+0.3).toFixed(2)+'"></span>';
        }}
        sf.innerHTML=h;
    }})();
    // Hiddify's own URL Scheme spec is: hiddify://import/<sublink>#<name>
    // The #name fragment is what Hiddify shows as the profile name before
    // it even fetches the sublink, and is used as a fallback if the
    // content's own #profile-title header is missing or fails to parse.
    const hiddifyProfileName = encodeURIComponent("エムエムディー-{link['label']}");
    const hiddifyImportUrl = "hiddify://import/" + subUrl + "#" + hiddifyProfileName;

    // Returns URL to the PNG icon for the given app name.
    // Falls back to SVG initials if the PNG file does not exist.
    function appIcon(name, bg) {{
        const encoded = encodeURIComponent(name) + '.png';
        return '/client/' + encoded;
    }}

    function appIconFallback(name, bg) {{
        const initials = name.replace(/[^A-Za-z0-9 ]/g,'').trim().split(/\\s+/).map(w => w[0]).join('').substring(0,2).toUpperCase();
        const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="72" height="72">`
            + `<rect width="72" height="72" rx="18" fill="${{bg}}"/>`
            + `<text x="36" y="47" font-family="Arial,Helvetica,sans-serif" font-size="26" font-weight="700" fill="#fff" text-anchor="middle">${{initials}}</text>`
            + `</svg>`;
        return 'data:image/svg+xml;utf8,' + encodeURIComponent(svg);
    }}

    const APPS = {{
        Android: [
            {{name:"Hiddify", color:"#2F6FED", action:"Tap to open", url:hiddifyImportUrl, downloadUrl:"https://play.google.com/store/apps/details?id=app.hiddify.com"}},
            {{name:"v2rayNG", color:"#16A34A", action:"Tap to open", url:"v2rayng://install-sub?url=" + encodeURIComponent(subUrl), downloadUrl:"https://github.com/2dust/v2rayNG/releases/download/2.2.6/v2rayNG_2.2.6-fdroid_arm64-v8a.apk"}},
            {{name:"V2Box", color:"#F97316", action:"Tap to open", url:"v2box://install-sub?url=" + encodeURIComponent(subUrl), downloadUrl:"https://play.google.com/store/apps/details?id=dev.hexasoftware.v2box"}},
            {{name:"Happ", color:"#7C3AED", action:"Tap to open", url:"happ://add/" + encodeURIComponent(subUrl), downloadUrl:"https://play.google.com/store/apps/details?id=com.happproxy"}},
            {{name:"NPV Tunnel", color:"#475569", action:"Tap to open", url:"npvtunnel://install-sub?url=" + encodeURIComponent(subUrl), downloadUrl:"https://play.google.com/store/apps/details?id=com.napsternetlabs.napsternetv"}},
        ],
        iOS: [
            {{name:"Hiddify", color:"#2F6FED", action:"Tap to open", url:hiddifyImportUrl, downloadUrl:"https://apps.apple.com/us/app/hiddify-proxy-vpn/id6596777532"}},
            {{name:"Happ", color:"#7C3AED", action:"Tap to open", url:"happ://add/" + encodeURIComponent(subUrl), downloadUrl:"https://apps.apple.com/us/app/happ-proxy-utility/id6504287215"}},
        ],
        Windows: [
            {{name:"Hiddify", color:"#2F6FED", action:"Tap to open", url:hiddifyImportUrl, downloadUrl:"https://github.com/hiddify/hiddify-app/releases"}},
            {{name:"v2rayN", color:"#16A34A", action:"Tap to copy link", url:null, downloadUrl:"https://en.v2rayn.org/download/"}},
        ],
    }};

    let currentPlatform = null;

    function setPlatform(p, el) {{
        const grid = document.getElementById('apps-container');
        // اگه روی همون چیپ کلیک شد، بسته شو
        if(currentPlatform === p && el && el.classList.contains('active')) {{
            el.classList.remove('active');
            currentPlatform = null;
            grid.classList.remove('show');
            return;
        }}
        currentPlatform = p;
        document.querySelectorAll('.chip').forEach(c => c.classList.remove('active'));
        if(el) el.classList.add('active');
        renderApps();
        grid.classList.add('show');
    }}

    function renderApps() {{
        const apps = APPS[currentPlatform] || [];
        const container = document.getElementById('apps-container');
        container.innerHTML = apps.map(a => `
            <div class="app-card">
                <div class="app-card-head" onclick="openApp('${{a.url || ''}}', '${{a.name}}', '${{a.fallbackUrl || ''}}')">
                    <img src="${{appIcon(a.name, a.color)}}" alt="app"
                        onerror="this.onerror=null;this.src=appIconFallback('${{a.name}}','${{a.color}}')"
                        style="width:36px;height:36px;border-radius:8px;display:block">
                    <div class="app-name">${{a.name}}</div>
                </div>
                <div class="app-card-actions">
                    ${{a.downloadUrl ? `<a class="app-btn app-btn-dl" href="${{a.downloadUrl}}" target="_blank" onclick="event.stopPropagation()">⬇️ دانلود</a>` : ''}}
                    <button class="app-btn app-btn-connect" onclick="event.stopPropagation();openApp('${{a.url || ''}}', '${{a.name}}', '${{a.fallbackUrl || ''}}')">🔗 اتصال</button>
                </div>
            </div>
        `).join('');
    }}

    // Tries to open an app via custom URL scheme. If the app doesn't take over
    // the page within a short window (meaning it isn't installed or the scheme
    // didn't register), tries a fallback scheme, and if that also fails,
    // copies the subscription link so the user can paste it manually.
    function tryOpenScheme(url, onFail) {{
        let didHide = false;
        const onVisibilityChange = () => {{ if (document.hidden) didHide = true; }};
        document.addEventListener('visibilitychange', onVisibilityChange);
        window.addEventListener('blur', onVisibilityChange, {{ once: true }});

        window.location.href = url;

        setTimeout(() => {{
            document.removeEventListener('visibilitychange', onVisibilityChange);
            if (!didHide) {{
                onFail();
            }}
        }}, 1500);
    }}

    function fallbackCopy(text) {{
        try {{
            var ta = document.createElement('textarea');
            ta.value = text; ta.style.position = 'fixed'; ta.style.left = '-9999px';
            document.body.appendChild(ta); ta.focus(); ta.select();
            document.execCommand('copy'); document.body.removeChild(ta);
        }} catch (e) {{}}
    }}
    function safeCopy(text) {{
        try {{
            if (navigator.clipboard && window.isSecureContext) {{
                navigator.clipboard.writeText(text).catch(() => fallbackCopy(text));
                return;
            }}
        }} catch (e) {{}}
        fallbackCopy(text);
    }}
    function openApp(url, name, fallbackUrl) {{
        if(!url) {{
            safeCopy(subUrl);
            showToast('لینک اشتراک کپی شد - ' + name + ' را باز کن و لینک را در آن پیست کن');
            return;
        }}

        safeCopy(subUrl);
        showToast('در حال باز کردن ' + name + ' - اگر خودکار اضافه نشد، لینک کپی شده؛ داخل اپ پیستش کن');

        tryOpenScheme(url, () => {{
            if (fallbackUrl) {{
                tryOpenScheme(fallbackUrl, () => {{
                    safeCopy(subUrl);
                    showToast(name + ' not detected - subscription link copied, paste it inside the app');
                }});
            }} else {{
                safeCopy(subUrl);
                showToast(name + ' not detected - subscription link copied, paste it inside the app');
            }}
        }});
    }}

    // از خودِ رشته‌ی share-link (vless:// یا trojan://) نوع پروتکل/ترابرد/امنیت واقعی رو تشخیص می‌ده
    // استخراج پرچم از اسم کانفیگ (اگه داشته باشه)
    function extractFlag(label) {{
        if(!label) return null;
        const m = label.match(/^([\\uD83C][\\uDDE6-\\uDDFF][\\uD83C][\\uDDE6-\\uDDFF])/);
        return m ? m[0] : null;
    }}

    function configBadge(cfg) {{
        try {{
            const scheme = cfg.split('://')[0].toUpperCase();
            const qIdx = cfg.indexOf('?');
            const hIdx = cfg.indexOf('#');
            const query = cfg.substring(qIdx + 1, hIdx === -1 ? undefined : hIdx);
            const params = new URLSearchParams(query);
            const type = (params.get('type') || 'ws').toLowerCase();
            const mode = (params.get('mode') || '').toLowerCase();
            const security = (params.get('security') || '').toLowerCase();
            let transportLabel = type === 'xhttp' ? ('XHTTP' + (mode ? ' (' + mode + ')' : '')) : type.toUpperCase();
            let secLabel = security === 'tls' ? 'TLS' : (security ? security.toUpperCase() : '');
            return [scheme, transportLabel, secLabel].filter(Boolean).join(' · ');
        }} catch (e) {{
            return 'VLESS · WS · TLS';
        }}
    }}

    // Render configs
    function renderConfigs() {{
        const list = document.getElementById('config-list');
        document.getElementById('configs-count').textContent = configs.length + ' کانفیگ';
        list.innerHTML = configs.map((cfg, i) => {{
            const parts = cfg.split('#');
            const remark = parts[1] ? decodeURIComponent(parts[1]) : 'Config ' + (i+1);
            return `
                <div class="config-item">
                    <div class="config-icon">${{extractFlag(remark) || '🌐'}}</div>
                    <div class="config-info">
                        <div class="config-name">${{remark}}</div>
                        <div class="config-type">${{configBadge(cfg)}}</div>
                    </div>
                    <div class="config-actions">
                        <button class="btn-copy" onclick="copyConfig('${{cfg.replace(/'/g,"\\'")}}')" title="Copy">کپی</button>
                        <button class="btn-qr" onclick="showQR('${{cfg.replace(/'/g,"\\'")}}',' ${{remark}}')" title="QR">QR</button>
                    </div>
                </div>
            `;
        }}).join('');
    }}

    function copyAllConfigs() {{
        if(!configs || configs.length === 0) {{
            showToast('کانفیگی برای کپی وجود ندارد');
            return;
        }}
        const allText = configs.join('\\n');
        safeCopy(allText);
        showToast(configs.length + ' کانفیگ کپی شد!');
    }}

    function copySub() {{
        safeCopy(subUrl);
        showToast('لینک اشتراک کپی شد!');
    }}

    function copyConfig(txt) {{
        safeCopy(txt);
        showToast('کانفیگ کپی شد!');
    }}

    function showQR(txt, name) {{
        document.getElementById('qr-modal-img').src = 'https://api.qrserver.com/v1/create-qr-code/?size=250x250&data=' + encodeURIComponent(txt);
        document.getElementById('qr-modal-name').textContent = name || '';
        document.getElementById('qr-modal').classList.add('show');
    }}

    function downloadQR() {{
        const a = document.createElement('a');
        a.href = document.getElementById('qr-modal-img').src;
        a.download = 'エムエムディー-config-qr.png';
        a.click();
    }}

    // Extracts host:port from a vless:// config link
    function parseHostPort(cfg) {{
        const m = cfg.match(/@([^:/?#]+):(\\d+)/);
        return m ? {{host: m[1], port: m[2]}} : null;
    }}

    // Asks the panel's own server to test connectivity to a config's host,
    // so the ping result reflects the server's real network path (and isn't
    // limited/blocked by the visitor's browser CORS rules).
    async function pingHost(host, port) {{
        try {{
            const r = await fetch('/api/ping-check?host=' + encodeURIComponent(host) + '&port=' + encodeURIComponent(port));
            if (!r.ok) return null;
            const d = await r.json();
            return d.reachable ? d.ms : null;
        }} catch (e) {{
            return null;
        }}
    }}

    async function pingAll() {{
        const btn = document.getElementById('ping-all-btn');
        if (btn) {{ btn.disabled = true; btn.textContent = '⏳ Testing...'; }}
        showToast('Testing ping for all configs...');

        await Promise.all(configs.map(async (cfg, i) => {{
            const badge = document.getElementById('ping-badge-' + i);
            if (badge) {{ badge.textContent = '...'; badge.style.color = 'var(--text3)'; }}
            const hp = parseHostPort(cfg);
            if (!hp) {{
                if (badge) {{ badge.textContent = 'N/A'; badge.style.color = 'var(--text3)'; }}
                return;
            }}
            const ms = await pingHost(hp.host, hp.port);
            if (!badge) return;
            if (ms === null) {{
                badge.textContent = 'Timeout';
                badge.style.color = 'var(--red)';
            }} else {{
                badge.textContent = ms + ' ms';
                badge.style.color = ms < 150 ? 'var(--green)' : ms < 400 ? 'var(--yellow)' : 'var(--red)';
            }}
        }}));

        if (btn) {{ btn.disabled = false; btn.textContent = '⚡ تست پینگ همه'; }}
        showToast('Ping test complete');
    }}

    function showToast(msg) {{
        const t = document.getElementById('toast');
        t.textContent = msg;
        t.className = 'toast show';
        clearTimeout(t._t);
        t._t = setTimeout(() => t.className = 'toast', 2500);
    }}

    renderConfigs();
</script>
</body>
</html>"""
    return html


async def generate_subscription_content(link: dict, uid: str, addresses: list[str]) -> str:
    used = await get_total_usage(uid)
    limit = link["limit_bytes"]
    expires_at_str = link.get("expires_at")
    usage_str = f"{_fmt_bytes(used)} / ∞" if limit == 0 else f"{_fmt_bytes(used)} / {_fmt_bytes(limit)}"
    secs_left = seconds_until_expiry(expires_at_str)
    if secs_left is None:
        expiry_str = "∞"
    elif secs_left == 0:
        expiry_str = "Expired"
    else:
        expiry_str = f"{secs_left // 86400} Days Left"
    
    links_out = links_for_all_variants(link, uid)
    for addr in addresses:
        links_out.extend(links_for_all_variants(link, uid, address=addr))

    external = (link.get("external_config") or "").strip()
    if external:
        for line in external.split("\n"):
            line = line.strip()
            if line and (line.startswith("vless://") or line.startswith("trojan://")):
                links_out.append(line)

    return "\n".join(links_out)

def generate_singbox_config(link: dict, uid: str, addresses: list[str]) -> str:
    """Hiddify's engine is sing-box, so give it sing-box's own native
    outbound JSON instead of the generic base64 vless list - removes any
    dependency on Hiddify's vless://-URL parser entirely."""
    domain = get_domain()

    def _vless_outbound(tag: str, server: str, port: int = DEFAULT_PORT) -> dict:
        return {
            "type": "vless",
            "tag": tag,
            "server": server,
            "server_port": port,
            "uuid": uid,
            "flow": "",
            "tls": {
                "enabled": True,
                "server_name": domain,
                "utls": {"enabled": True, "fingerprint": "chrome"},
            },
            "transport": {
                "type": "ws",
                "path": f"/ws/vless/{uid}?ed=2048",
                "headers": {"Host": domain},
            },
        }

    tags = [f"{link['label']}"]
    outbounds = [_vless_outbound(tags[0], domain)]
    for i, addr in enumerate(addresses):
        tag = f"エムエムディー-{link['label']}-IP{i+1}"
        tags.append(tag)
        outbounds.append(_vless_outbound(tag, addr))

    outbounds.append({"type": "direct", "tag": "direct"})
    outbounds.append({"type": "block", "tag": "block"})
    outbounds.append({
        "type": "selector",
        "tag": "proxy",
        "outbounds": tags + ["direct"],
        "default": tags[0],
    })

    config = {
        "log": {"level": "warn"},
        "dns": {"servers": [{"tag": "dns-remote", "address": "https://1.1.1.1/dns-query"}]},
        "outbounds": outbounds,
        "route": {"final": "proxy", "auto_detect_interface": True},
    }
    return json.dumps(config, ensure_ascii=False, indent=2)

def _build_clash_proxy_from_vless(vless_url: str, slot: int, node: dict) -> str | None:
    """یه vless:// link رو به فرمت YAML Clash تبدیل می‌کنه."""
    try:
        import urllib.parse as _up
        line = vless_url.strip()
        if not line.startswith("vless://"):
            return None

        body = line[8:]
        if "#" in body:
            body, remark = body.split("#", 1)
            remark = _up.unquote(remark)
        else:
            remark = f"{node.get('name', 'Node')}-{slot}"

        if "?" in body:
            body, query = body.split("?", 1)
        else:
            query = ""

        if "@" in body:
            cred, addr = body.split("@", 1)
        else:
            cred, addr = "", body

        if ":" in addr:
            host, port = addr.rsplit(":", 1)
        else:
            host, port = addr, "443"

        params = dict(_up.parse_qsl(query))
        sni = params.get("sni", params.get("host", host))
        fp = params.get("fp", "chrome")
        ws_path = params.get("path", "/")
        host_hdr = params.get("host", host)

        # نام نمایشی (پرچم دار)
        flag = node.get("flag", "🌐")
        proxy_name = f"{flag} {remark}"

        return (
            f'  - name: "{proxy_name}"\n'
            f'    type: vless\n'
            f'    server: {host}\n'
            f'    port: {port}\n'
            f'    uuid: {cred}\n'
            f'    udp: true\n'
            f'    tls: true\n'
            f'    skip-cert-verify: false\n'
            f'    servername: {sni}\n'
            f'    client-fingerprint: {fp}\n'
            f'    network: ws\n'
            f'    ws-opts:\n'
            f'      path: {ws_path}\n'
            f'      headers:\n'
            f'        Host: {host_hdr}\n'
        )
    except Exception as e:
        logger.warning(f"[CLASH] Failed to build proxy from vless: {e}")
        return None


def _append_proxies_to_clash(clash_yaml: str, new_proxies: list[str]) -> str:
    """کانفیگ‌های جدید رو به Clash YAML اضافه می‌کنه."""
    try:
        lines = clash_yaml.split("\n")

        # پیدا کردن محل proxies:
        proxies_idx = None
        for i, line in enumerate(lines):
            if line.strip() == "proxies:":
                proxies_idx = i
                break

        if proxies_idx is None:
            logger.warning("[CLASH] Could not find 'proxies:' in clash yaml")
            return clash_yaml

        # اضافه کردن proxies جدید بعد از proxies:
        insert_at = proxies_idx + 1
        lines = lines[:insert_at] + new_proxies + lines[insert_at:]

        # استخراج اسم‌های جدید
        new_names = []
        for p in new_proxies:
            for line in p.split("\n"):
                if line.strip().startswith("- name:"):
                    name = line.split(":", 1)[1].strip().strip('"').strip("'")
                    new_names.append(name)
                    break

        # اضافه کردن به Proxy Group ها (Proxy و Auto)
        new_yaml = "\n".join(lines)
        
        # اضافه کردن هر اسم به گروه Proxy
        import re
        def add_to_group(match):
            group_content = match.group(0)
            for name in new_names:
                # چک کن اگه اسم قبلاً هست، دوباره اضافه نکن
                if f'"{name}"' not in group_content and f"'{name}'" not in group_content:
                    group_content = group_content + f'      - "{name}"\n'
            return group_content
        
        # Pattern: proxies:\n (چند تا خط با - "xxx"\n) تا خط بعدی که خالی یا ست
        pattern = r'(    proxies:\n(?:      - "[^"]+"\n)+)'
        new_yaml = re.sub(pattern, add_to_group, new_yaml)

        return new_yaml
    except Exception as e:
        logger.warning(f"[CLASH] Failed to append proxies: {e}")
        return clash_yaml


async def generate_clash_config(link: dict, uid: str, addresses: list[str]) -> str:
    domain = get_domain()
    used = await get_total_usage(uid)
    limit = link["limit_bytes"]
    expires_at_str = link.get("expires_at")
    usage_str = f"{_fmt_bytes(used)} / ∞" if limit == 0 else f"{_fmt_bytes(used)} / {_fmt_bytes(limit)}"
    secs_left = seconds_until_expiry(expires_at_str)
    if secs_left is None:
        expiry_str = "∞"
    elif secs_left == 0:
        expiry_str = "Expired"
    else:
        expiry_str = f"{secs_left // 86400} Days Left"

    variants = sanitize_variants(link.get("variants"))

    def _proxy_entry(auth: str, fp: str, name: str, server: str, port: int = DEFAULT_PORT) -> str:
        cred_line = f'    uuid: {uid}\n' if auth == "vless" else f'    password: {uid}\n'
        return (
            f'  - name: "{name}"\n'
            f'    type: {auth}\n'
            f'    server: {server}\n'
            f'    port: {port}\n'
            f'{cred_line}'
            f'    udp: true\n'
            f'    tls: true\n'
            f'    skip-cert-verify: false\n'
            f'    servername: {domain}\n'
            f'    client-fingerprint: {fp}\n'
            f'    network: ws\n'
            f'    ws-opts:\n'
            f'      path: /ws/{auth}/{uid}\n'
            f'      headers:\n'
            f'        Host: {domain}\n'
        )

    # فقط auth هایی که فعالن و ترابردشون ws هست رو کلش می‌سازیم (محدودیت خودِ این export)
    active_auths = [a for a in AUTH_TYPES if variants[a]["enabled"] and variants[a]["transport"] == "ws"]

    proxies = []
    proxy_name_list = []
    for auth in active_auths:
        fp = variants[auth]["fingerprint"]
        suffix = "" if len(active_auths) == 1 else f"-{auth.upper()}"
        name0 = f"{link['label']}{suffix}"
        proxies.append(_proxy_entry(auth, fp, name0, domain))
        proxy_name_list.append(name0)
        for i, addr in enumerate(addresses):
            name_i = f"{link['label']}{suffix}-IP{i+1}"
            proxies.append(_proxy_entry(auth, fp, name_i, addr))
            proxy_name_list.append(name_i)

      # اضافه کردن کانفیگ‌های خارجی (vless://)
    external = (link.get("external_config") or "").strip()
    if external:
        import urllib.parse as _up
        for line in external.split("\n"):
            line = line.strip()
            if not line:
                continue
            if line.startswith("vless://"):
                try:
                    # parse vless://uuid@host:port?query#remark
                    body = line[8:]
                    if "#" in body:
                        body, remark = body.split("#", 1)
                        remark = _up.unquote(remark)
                    else:
                        remark = "External"
                    if "?" in body:
                        body, query = body.split("?", 1)
                    else:
                        query = ""
                    if "@" in body:
                        cred, addr = body.split("@", 1)
                    else:
                        cred, addr = "", body
                    if ":" in addr:
                        host, port = addr.rsplit(":", 1)
                    else:
                        host, port = addr, "443"
                    params = dict(_up.parse_qsl(query))
                    sni = params.get("sni", params.get("host", host))
                    fp = params.get("fp", "chrome")
                    ws_path = params.get("path", "/")
                    host_hdr = params.get("host", host)
                    ext_yaml = (
                        f'  - name: "{remark}"\n'
                        f'    type: vless\n'
                        f'    server: {host}\n'
                        f'    port: {port}\n'
                        f'    uuid: {cred}\n'
                        f'    udp: true\n'
                        f'    tls: true\n'
                        f'    skip-cert-verify: false\n'
                        f'    servername: {sni}\n'
                        f'    client-fingerprint: {fp}\n'
                        f'    network: ws\n'
                        f'    ws-opts:\n'
                        f'      path: {ws_path}\n'
                        f'      headers:\n'
                        f'        Host: {host_hdr}\n'
                    )
                    proxies.append(ext_yaml)
                    proxy_name_list.append(remark)
                except Exception as e:
                    logger.warning(f"Failed to parse external config for Clash: {e}")
    proxies_yaml = "\n".join(proxies)
    proxy_names = "\n".join(f'      - "{p}"' for p in proxy_name_list)

    return (
        f"# エムエムディー Panel - {link['label']}\n"
        f"# {usage_str} | {expiry_str}\n"
        f"port: 7890\n"
        f"socks-port: 7891\n"
        f"mode: rule\n"
        f"log-level: info\n"
        f"external-controller: 127.0.0.1:9090\n"
        f"ipv6: true\n"
        f"allow-lan: false\n"
        f"find-process-mode: strict\n"
        f"\n"
        f"proxies:\n"
        f"{proxies_yaml}\n"
        f"\n"
        f"proxy-groups:\n"
        f'  - name: Proxy\n'
        f'    type: select\n'
        f'    proxies:\n'
        f'{proxy_names}\n'
        f'  - name: Auto\n'
        f'    type: url-test\n'
        f'    url: http://www.gstatic.com/generate_204\n'
        f'    interval: 300\n'
        f'    tolerance: 50\n'
        f'    proxies:\n'
        f'{proxy_names}\n'
        f"\n"
        f"rules:\n"
        f"  - DOMAIN-SUFFIX,google.com,Proxy\n"
        f"  - DOMAIN-SUFFIX,youtube.com,Proxy\n"
        f"  - DOMAIN-SUFFIX,github.com,Proxy\n"
        f"  - DOMAIN-SUFFIX,telegram.org,Proxy\n"
        f"  - DOMAIN-KEYWORD,netflix,Proxy\n"
        f"  - GEOIP,IR,DIRECT\n"
        f"  - GEOSITE,cn,DIRECT\n"
        f"  - MATCH,Proxy\n"
    )

@app.get("/sub/{uid}")
async def subscription_endpoint(uid: str, request: Request):
    async with LINKS_LOCK:
        link = LINKS.get(uid)
        if link is None:
            raise HTTPException(status_code=404, detail="link not found")
        link = dict(link)
        
    if not link["active"]:
        raise HTTPException(status_code=403, detail="link disabled")
        
    expires_at = parse_expires_at(link.get("expires_at"))
    if expires_at is not None and expires_at < datetime.now(timezone.utc):
        raise HTTPException(status_code=403, detail="link expired")

    async with CUSTOM_ADDRESSES_LOCK:
        addresses = list(CUSTOM_ADDRESSES)

    ua = request.headers.get("user-agent", "").lower()
    accept = request.headers.get("accept", "").lower()

    # Many VPN client apps (Hiddify, NapsternetV, v2rayNG, sing-box front-ends,
    # etc.) use HTTP libraries (Dio/OkHttp/etc.) that sometimes send a
    # browser-like User-Agent and/or a permissive Accept header for
    # compatibility with CDNs. If we only check for "mozilla"+"text/html" we
    # misclassify these real clients as browsers and hand them the HTML
    # landing page, which they can't parse ("unable to determine config
    # format"). So known client fingerprints are checked FIRST and always
    # win, regardless of what Accept/UA otherwise look like.
    known_client_markers = [
        "hiddify", "napsternet", "v2rayng", "v2box", "nekoray", "nekobox",
        "sing-box", "singbox", "streisand", "karing", "shadowrocket",
        "quantumult", "surge", "loon", "matsuri", "husi", "clash", "stash",
        "verge", "clashx", "clashmeta", "cfw", "dart", "okhttp",
    ]
    is_known_client = any(x in ua for x in known_client_markers)

    is_browser = (
        not is_known_client
        and any(x in ua for x in ["mozilla", "chrome", "safari", "opera", "edge"])
        and "text/html" in accept
    )

    if is_browser:
        return HTMLResponse(content=await generate_landing_page(link, uid, addresses))

    is_clash = ("hiddify" not in ua) and any(x in ua for x in ["clash", "stash", "verge", "clashx", "clashmeta", "cfw"])

    total_bytes = link["limit_bytes"] if link["limit_bytes"] > 0 else UNLIMITED_QUOTA_BYTES
    expire_ts = 0
    if expires_at is not None:
        expire_ts = int(expires_at.timestamp())

    if is_clash:
        clash_content = await generate_clash_config(link, uid, addresses)

        # ⭐ اضافه کردن کانفیگ‌های نودها به Clash
        node_proxies = []
        for slot in range(1, MAX_NODES + 1):
            node = get_node_by_slot(slot)
            if node and node.get("address") and node.get("status") == "online":
                try:
                    from nodes import get_config_from_node
                    node_config = await get_config_from_node(slot, uid)
                    if node_config:
                        node_proxy = _build_clash_proxy_from_vless(node_config, slot, node)
                        if node_proxy:
                            node_proxies.append(node_proxy)
                            logger.info(f"[CLASH] Added node slot {slot} to clash config")
                except Exception as e:
                    logger.warning(f"[CLASH] Failed to get config from node slot {slot}: {e}")

        # اگه Node داشتیم، به Clash config اضافه کن
        if node_proxies:
            clash_content = _append_proxies_to_clash(clash_content, node_proxies)
            logger.info(f"[CLASH] Added {len(node_proxies)} node(s) to clash config")

        headers = {
            "Content-Type": "text/yaml; charset=utf-8",
            "Content-Disposition": 'attachment; filename="clash.yaml"',
            "profile-update-interval": "6",
            "subscription-userinfo": f"upload={await get_total_usage(uid)}; download=0; total={total_bytes}; expire={expire_ts}",
        }
        return Response(content=clash_content, headers=headers)

    # ⭐ کانفیگ مستر
    sub_content = await generate_subscription_content(link, uid, addresses)
    
    # ⭐ کانفیگ‌های نودها (فقط online ها)
    for slot in range(1, MAX_NODES + 1):
        node = get_node_by_slot(slot)
        if node and node.get("address") and node.get("status") == "online":
            try:
                from nodes import get_config_from_node
                node_config = await get_config_from_node(slot, uid)
                if node_config:
                    sub_content += "\n" + node_config
            except Exception as e:
                logger.warning(f"[SUB] Failed to get config from node slot {slot}: {e}")
    headers = {
        "Content-Type": "text/plain; charset=utf-8",
        "profile-update-interval": "6",
        "profile-title": "base64:" + base64.b64encode(f"エムエムディー-{link['label']}".encode()).decode(),
        "subscription-userinfo": f"upload={await get_total_usage(uid)}; download=0; total={total_bytes}; expire={expire_ts}",
    }

    encoded = base64.b64encode(sub_content.encode()).decode()
    return Response(content=encoded, headers=headers)

RELAY_BUF = 128 * 1024

async def parse_vless_header(first_chunk: bytes):
    if len(first_chunk) < 24:
        raise ValueError("chunk too small")
    pos = 1 + 16
    addon_len = first_chunk[pos]
    pos += 1 + addon_len
    command = first_chunk[pos]
    pos += 1
    port = int.from_bytes(first_chunk[pos:pos + 2], "big")
    pos += 2
    addr_type = first_chunk[pos]
    pos += 1
    if addr_type == 1:
        addr_bytes = first_chunk[pos:pos + 4]
        pos += 4
        address = ".".join(str(b) for b in addr_bytes)
    elif addr_type == 2:
        domain_len = first_chunk[pos]
        pos += 1
        address = first_chunk[pos:pos + domain_len].decode("utf-8", errors="ignore")
        pos += domain_len
    elif addr_type == 3:
        addr_bytes = first_chunk[pos:pos + 16]
        pos += 16
        address = ":".join(f"{addr_bytes[i]:02x}{addr_bytes[i+1]:02x}" for i in range(0, 16, 2))
    else:
        raise ValueError(f"unknown address type: {addr_type}")
    return command, address, port, first_chunk[pos:]

async def parse_trojan_header(first_chunk: bytes):
    """پارس هدر Trojan: hex(SHA224(password))[56] + CRLF + (CMD+ATYP+DST.ADDR+DST.PORT) + CRLF + payload.
    مقدار hash پسورد اعتبارسنجی نمی‌شه چون احراز هویت واقعی همون uid مخفیِ توی
    مسیر URL هست (دقیقاً مثل رفتار فعلیِ پنل برای VLESS)."""
    if len(first_chunk) < 56 + 2 + 1 + 1 + 2 + 2:
        raise ValueError("chunk too small")
    pos = 56
    if first_chunk[pos:pos + 2] != b"\r\n":
        raise ValueError("invalid trojan header (missing CRLF after hash)")
    pos += 2
    command = first_chunk[pos]
    pos += 1
    addr_type = first_chunk[pos]
    pos += 1
    if addr_type == 1:
        addr_bytes = first_chunk[pos:pos + 4]
        pos += 4
        address = ".".join(str(b) for b in addr_bytes)
    elif addr_type == 3:
        domain_len = first_chunk[pos]
        pos += 1
        address = first_chunk[pos:pos + domain_len].decode("utf-8", errors="ignore")
        pos += domain_len
    elif addr_type == 4:
        addr_bytes = first_chunk[pos:pos + 16]
        pos += 16
        address = ":".join(f"{addr_bytes[i]:02x}{addr_bytes[i+1]:02x}" for i in range(0, 16, 2))
    else:
        raise ValueError(f"unknown trojan address type: {addr_type}")
    port = int.from_bytes(first_chunk[pos:pos + 2], "big")
    pos += 2
    if first_chunk[pos:pos + 2] != b"\r\n":
        raise ValueError("invalid trojan header (missing trailing CRLF)")
    pos += 2
    return command, address, port, first_chunk[pos:]

async def parse_proxy_header(auth: str, first_chunk: bytes):
    """بر اساس auth گرفته‌شده از مسیر URL (vless یا trojan)، هدر رو با پارسر درست می‌خونه."""
    if auth == "trojan":
        return await parse_trojan_header(first_chunk)
    return await parse_vless_header(first_chunk)

def response_prefix_for_protocol(auth: str) -> bytes:
    """VLESS یک پاسخ ۲ بایتی (version=0 + no addons) قبل از اولین چانک دیتای برگشتی
    می‌فرسته؛ Trojan چنین چیزی نداره و کاملاً raw pass-through هست."""
    return b"" if auth == "trojan" else b"\x00\x00"

async def check_quota(uid: str, extra_bytes: int) -> bool:
    async with LINKS_LOCK:
        link = LINKS.get(uid)
        if link is None or not link["active"]:
            return False
        expires_at = parse_expires_at(link.get("expires_at"))
        if expires_at is not None and expires_at < datetime.now(timezone.utc):
            return False
        if link["limit_bytes"] == 0:
            return True
        return (link["used_bytes"] + extra_bytes) <= link["limit_bytes"]

async def add_usage(uid: str, n: int):
    async with LINKS_LOCK:
        if uid in LINKS:
            LINKS[uid]["used_bytes"] += n

async def check_and_add_usage(uid: str, extra_bytes: int) -> bool:
    """Atomically check quota/expiry/active state and commit usage in a
    single lock acquisition. Doing this as two separate locked calls
    (check_quota then add_usage) let concurrent chunks - e.g. the upload
    and download directions of the same connection racing each other -
    both pass the check before either had committed, which could push a
    link's used_bytes past its limit. It also doubled lock contention on
    every single packet relayed, which was a real throughput bottleneck
    under load. This does both in one step."""
    async with LINKS_LOCK:
        link = LINKS.get(uid)
        if link is None or not link["active"]:
            return False
        expires_at = parse_expires_at(link.get("expires_at"))
        if expires_at is not None and expires_at < datetime.now(timezone.utc):
            return False
        if link["limit_bytes"] != 0:
            total_used = link["used_bytes"] + get_cached_node_usage(uid)
            if (total_used + extra_bytes) > link["limit_bytes"]:
                return False
        link["used_bytes"] += extra_bytes
        return True

async def ws_to_tcp(websocket, writer, conn_id, link_uid):
    try:
        while True:
            msg = await websocket.receive()
            if msg["type"] == "websocket.disconnect":
                break
            data = msg.get("bytes") or (msg.get("text") or "").encode()
            if not data:
                continue
            size = len(data)
            if not await check_and_add_usage(link_uid, size):
                await websocket.close(code=1008, reason="quota exceeded")
                break
            record_dashboard_bytes(size, download=False)
            stats["total_bytes"] += size
            stats["total_requests"] += 1
            async with connections_lock:
                if conn_id in connections:
                    connections[conn_id]["bytes"] += size
                    connections[conn_id]["last_seen"] = time.time()
            now = datetime.now(timezone.utc)
            hourly_traffic[now.strftime("%Y-%m-%d %H:00")] += size
            daily_traffic[now.strftime("%Y-%m-%d")] += size
            try:
                writer.write(data)
                await writer.drain()
                presence.traffic(connections.get(conn_id), size)
            except Exception:
                break
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        try:
            if not writer.is_closing():
                writer.write_eof()
        except Exception:
            pass

async def tcp_to_ws(websocket, reader, conn_id, link_uid, resp_prefix: bytes = b"\x00\x00"):
    first = True
    try:
        while True:
            data = await reader.read(RELAY_BUF)
            if not data:
                break
            size = len(data)
            if not await check_and_add_usage(link_uid, size):
                await websocket.close(code=1008, reason="quota exceeded")
                break
            record_dashboard_bytes(size, download=True)
            stats["total_bytes"] += size
            async with connections_lock:
                if conn_id in connections:
                    connections[conn_id]["bytes"] += size
                    connections[conn_id]["last_seen"] = time.time()
            now = datetime.now(timezone.utc)
            hourly_traffic[now.strftime("%Y-%m-%d %H:00")] += size
            daily_traffic[now.strftime("%Y-%m-%d")] += size
            try:
                await websocket.send_bytes((resp_prefix + data) if (first and resp_prefix) else data)
                presence.traffic(connections.get(conn_id), size)
                first = False
            except Exception:
                break
    except Exception:
        pass

@app.websocket("/ws/{auth}/{uuid}")
async def websocket_tunnel(websocket: WebSocket, auth: str, uuid: str):
    await ensure_default_link()

    if auth not in AUTH_TYPES:
        await websocket.close(code=1008)
        return

    async with LINKS_LOCK:
        link_data = LINKS.get(uuid)
        if link_data is None or not link_data["active"]:
            await websocket.close(code=1008)
            return
        variant = link_data.get("variants", {}).get(auth)
        if not variant or not variant.get("enabled") or variant.get("transport") != "ws":
            await websocket.close(code=1008)
            return
        link_data_copy = dict(link_data)

    expires_at = parse_expires_at(link_data_copy.get("expires_at"))
    if expires_at is not None and expires_at < datetime.now(timezone.utc):
        await websocket.close(code=1008)
        return

    try:
        client_ip = ip_slots.peer_ip(websocket)
        leave_ip = await ip_seats.join(uuid, client_ip, lambda: websocket.close(code=1008))
    except HTTPException:
        await websocket.close(code=1008)
        return

    # Xray/V2Ray clients that request early data (ws ?ed=... in the link)
    # smuggle the first chunk of the VLESS request inside the
    # Sec-WebSocket-Protocol header of the upgrade request itself, so it
    # arrives in the same TCP packet as the handshake instead of a separate
    # round trip after accept(). Echoing the header back keeps the handshake
    # spec-compliant for clients that check it.
    early_data_hdr = websocket.headers.get("sec-websocket-protocol")
    early_data = b""
    if early_data_hdr:
        try:
            padded = early_data_hdr + "=" * (-len(early_data_hdr) % 4)
            early_data = base64.urlsafe_b64decode(padded)
        except Exception:
            early_data = b""
    writer = None
    conn_id = None
    try:
        await websocket.accept(subprotocol=early_data_hdr if early_data_hdr else None)
        if early_data:
            first_chunk = early_data
        else:
            first_msg = await asyncio.wait_for(websocket.receive(), timeout=15.0)
            if first_msg["type"] == "websocket.disconnect":
                return
            first_chunk = first_msg.get("bytes") or (first_msg.get("text") or "").encode()
            if not first_chunk:
                return

        try:
            command, address, port, initial_payload = await parse_proxy_header(auth, first_chunk)
        except ValueError as e:
            logger.warning(f"Invalid proxy header: {e}")
            await websocket.close(code=1008, reason="invalid header")
            return

        conn_id = secrets.token_urlsafe(8)
        async with connections_lock:
            connections[conn_id] = {
                "uuid": uuid, "ip": client_ip,
                "connected_at": datetime.now(timezone.utc).isoformat(),
                "last_seen": time.time(),
                "bytes": 0,
            }
            connection_sockets[conn_id] = websocket
            link_ip_map[uuid].add(client_ip)

        await _log_connection_event("connect", link_data_copy.get("label", uuid), uuid, client_ip)

        size = len(first_chunk)
        if not await check_and_add_usage(uuid, size):
            await websocket.close(code=1008, reason="quota exceeded")
            return
        record_dashboard_bytes(size, download=False)
        stats["total_bytes"] += size
        stats["total_requests"] += 1
        async with connections_lock:
            if conn_id in connections:
                connections[conn_id]["bytes"] += size
        now = datetime.now(timezone.utc)
        hourly_traffic[now.strftime("%Y-%m-%d %H:00")] += size
        daily_traffic[now.strftime("%Y-%m-%d")] += size

        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(address, port), timeout=10.0
        )
        # Disable Nagle's algorithm on the backend TCP socket. Without this,
        # small proxied packets (the common case for interactive/streaming
        # traffic) can sit buffered for up to ~40ms waiting to be coalesced,
        # which is felt as real added latency/slowness on every config.
        try:
            backend_sock = writer.get_extra_info("socket")
            if backend_sock is not None:
                backend_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except (OSError, AttributeError):
            pass

        if initial_payload and not await check_and_add_usage(uuid, len(initial_payload)):
            await websocket.close(code=1008, reason="quota exceeded")
            return

        if initial_payload:
            p_size = len(initial_payload)
            stats["total_bytes"] += p_size
            async with connections_lock:
                if conn_id in connections:
                    connections[conn_id]["bytes"] += p_size
            now = datetime.now(timezone.utc)
            hourly_traffic[now.strftime("%Y-%m-%d %H:00")] += p_size
            daily_traffic[now.strftime("%Y-%m-%d")] += p_size
            try:
                writer.write(initial_payload)
                await writer.drain()
                presence.traffic(connections.get(conn_id), p_size)
            except Exception:
                pass

        task_up = asyncio.create_task(ws_to_tcp(websocket, writer, conn_id, uuid))
        task_down = asyncio.create_task(tcp_to_ws(websocket, reader, conn_id, uuid, resp_prefix=response_prefix_for_protocol(auth)))
        done, pending = await asyncio.wait({task_up, task_down}, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass

    except WebSocketDisconnect:
        pass
    except Exception as exc:
        stats["total_errors"] += 1
        error_logs.append({"error": str(exc), "time": datetime.now(timezone.utc).isoformat()})
        logger.exception("WebSocket error")
        try:
            await websocket.close(code=1011)
        except Exception:
            pass
    finally:
        leave_ip()
        if writer:
            try:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), 2)
            except Exception:
                pass
        if conn_id:
            async with connections_lock:
                info = connections.pop(conn_id, None)
                connection_sockets.pop(conn_id, None)
                if info:
                    uid = info.get("uuid")
                    ip = info.get("ip")
                    if uid and ip:
                        has_other = any(
                            c.get("uuid") == uid and c.get("ip") == ip
                            for c in connections.values()
                        )
                        if not has_other:
                            if uid in link_ip_map:
                                link_ip_map[uid].discard(ip)
                                if not link_ip_map[uid]:
                                    link_ip_map.pop(uid, None)
            if info:
                try:
                    connected_at = datetime.fromisoformat(info["connected_at"])
                    duration_s = max(0, int((datetime.now(timezone.utc) - connected_at).total_seconds()))
                except Exception:
                    duration_s = 0
                async with LINKS_LOCK:
                    label = LINKS.get(info.get("uuid"), {}).get("label", info.get("uuid", uuid))
                extra = f"duration {duration_s}s, {_fmt_bytes(info.get('bytes', 0))}"
                await _log_connection_event("disconnect", label, info.get("uuid", uuid), info.get("ip", client_ip), extra)

# ══════════════════════════════════════════════════════════════════════════════
# XHTTP transport (packet-up / stream-up) — جدا شده به xhttp_transport.py
# ══════════════════════════════════════════════════════════════════════════════
from xhttp_transport import router as xhttp_router
app.include_router(xhttp_router)
# ═══════════════════════════════════════════════════════════════════════
# Node System — فایل nodes.py رو import کن
# ═══════════════════════════════════════════════════════════════════════
from nodes import (
    init_default_slots,
    get_all_nodes,
    get_node_by_slot,
    update_node,
    clear_node,
    update_node_status,
    test_node_connection,
    test_all_nodes,
    push_user_to_node,
    push_user_to_all_nodes,
    node_health_check_loop,
    DEFAULT_SLOTS,
    delete_user_from_all_nodes,
    sync_user_to_all_nodes,
    reset_usage_on_all_nodes,
    get_config_from_node, 
    report_usage_to_master_loop,
)

# ── HTML Panel (Gold/Neon Theme) ─────────────────────────────────────────
PANEL_HTML = r"""<!DOCTYPE html>
<html lang="en" class="login-scene">
<head>
<meta charset="UTF-8">
<style>
html.login-scene,html.login-scene body{background:#08080b;transition:none}
html.login-scene .bg-fixed,html.login-scene .grid-fixed,html.login-scene .panel-stars{display:none}
#login-page.login-pending .login-box{visibility:hidden}
html.idle-check{background:#08080b}
html.idle-check body,html.login-scene .mo,html.login-scene .toast{visibility:hidden!important}
</style>
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<title>カラス</title>
<link rel="icon" type="image/svg+xml" sizes="any" href="data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgLTEyIDE0NCAxNDQiIHdpZHRoPSIxNDQiIGhlaWdodD0iMTQ0Ij48ZGVmcz48bGluZWFyR3JhZGllbnQgaWQ9ImtyLWVkZ2UiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iMzgiIHkxPSIxNyIgeDI9Ijc5IiB5Mj0iMTAyIj48c3RvcCBzdG9wLWNvbG9yPSIjNjRlZmJjIi8+PHN0b3Agb2Zmc2V0PSIuNDMiIHN0b3AtY29sb3I9IiNjYWY4ZWYiLz48c3RvcCBvZmZzZXQ9Ii43NSIgc3RvcC1jb2xvcj0iI2JjOWJmZiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzk5NTJlZCIvPjwvbGluZWFyR3JhZGllbnQ+PGxpbmVhckdyYWRpZW50IGlkPSJrci1pbmsiIGdyYWRpZW50VW5pdHM9InVzZXJTcGFjZU9uVXNlIiB4MT0iNDIiIHkxPSIxMCIgeDI9IjY3IiB5Mj0iMTA0Ij48c3RvcCBzdG9wLWNvbG9yPSIjMTk0ODNmIi8+PHN0b3Agb2Zmc2V0PSIuMzMiIHN0b3AtY29sb3I9IiMxMDFiMjIiLz48c3RvcCBvZmZzZXQ9Ii41OSIgc3RvcC1jb2xvcj0iIzBiMGIxMyIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzI4MTY0MSIvPjwvbGluZWFyR3JhZGllbnQ+PGxpbmVhckdyYWRpZW50IGlkPSJrci1xdWlsbCIgeDE9IjAiIHkxPSIxIiB4Mj0iLjgiIHkyPSIuMiI+PHN0b3Agc3RvcC1jb2xvcj0iI2FmNzRmZiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzkyNzFlZCIgc3RvcC1vcGFjaXR5PSIwIi8+PC9saW5lYXJHcmFkaWVudD48L2RlZnM+PHBhdGggZmlsbD0idXJsKCNrci1pbmspIiBzdHJva2U9InVybCgja3ItZWRnZSkiIHN0cm9rZS13aWR0aD0iNSIgc3Ryb2tlLWxpbmVqb2luPSJyb3VuZCIgZD0iTTcgODBDMjAgNjMgMjAgMzkgMzMgMjRDNDkgNSA3NiA0IDk0IDMwQzExNyAzNSAxMzIgNDQgMTM4IDYxUTEyNiA1NSAxMDUgNTdMODggNjBRNzkgNjkgODEgODVMNzQgODBRNzEgOTggNTQgMTEyTDU3IDk0TDM0IDEwNUw0NCA4NEwxNyA5NUwyOSA3MVoiLz48cGF0aCBmaWxsPSIjNmJlZWMzIiBkPSJNMjIgNThRMzYgNSA3MiAxN0M0OCAxNSAzNyAzOCAyMiA1OFoiLz48cGF0aCBmaWxsPSIjNWZiZGFkIiBvcGFjaXR5PSIuNTgiIGQ9Ik0zMCA1OVE0NSAyMyA2NyAyMlE0OCAyOCAzMCA1OVoiLz48cGF0aCBmaWxsPSJ1cmwoI2tyLXF1aWxsKSIgZD0iTTE5IDkwTDY0IDQyUTUyIDcyIDE5IDkwTTM3IDEwMEw3NCA1M1E2NSA4MyAzNyAxMDBNNTYgMTA4TDc2IDY3UTcyIDk1IDU2IDEwOCIvPjxwYXRoIGZpbGw9IiMwYTBjMTIiIGQ9Ik00OSA0MlE3MyAyNiA5NCAzMEw4NiA1Mkw1NCA1NEw2NCA0M1oiLz48cGF0aCBmaWxsPSJ1cmwoI2tyLWVkZ2UpIiBkPSJNOTIgMzJRMTE5IDM3IDEzNCA1NlExMTEgNDQgODQgNDdaIi8+PHBhdGggZmlsbD0iIzM1NTQ1OSIgZD0iTTg4IDQ0TDk4IDM2TDEwNCAzOEw5NiAzOVoiLz48cGF0aCBmaWxsPSIjYWNhNGNjIiBkPSJNODQgNTFRMTA4IDQ4IDEyOSA1NFExMDkgNTIgODggNThaIi8+PHBhdGggZmlsbD0iIzY4ZmFjMSIgZD0iTTYxIDM2UTcyIDM2IDgyIDQxUTY5IDUxIDYxIDM2WiIvPjxjaXJjbGUgY3g9IjcyIiBjeT0iNDAiIHI9IjMiIGZpbGw9IiMwOTEzMTUiLz48Y2lyY2xlIGN4PSI3My40IiBjeT0iMzkuNCIgcj0iMS4xNSIgZmlsbD0id2hpdGUiLz48L3N2Zz4=">
<link href="https://fonts.googleapis.com/css2?family=Cinzel:wght@700;900&family=Inter:wght@300;400;500;600;700&family=Vazirmatn:wght@400;600;700;800&display=swap" rel="stylesheet">
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.js"></script>
<style>
*{margin:0;padding:0;box-sizing:border-box}
:root{
  --gold:#3b82f6;--gold2:#60a5fa;--gold3:#2563eb;--gold-dim:rgba(59,130,246,0.18);
  --black:#060b16;--black2:#0a1220;--black3:#111b2e;
  --surface:rgba(12,22,42,0.65);--surface2:rgba(18,32,58,0.55);--surface3:rgba(28,45,75,0.5);
  --border:rgba(96,165,250,0.18);--border2:rgba(96,165,250,0.35);
  --text:rgba(255,255,255,0.94);--text2:rgba(147,197,253,0.85);--text3:rgba(255,255,255,0.42);
  --gold-glow:0 0 28px rgba(59,130,246,0.35);
  --green:#4ade80;--green-dim:rgba(74,222,128,0.12);
  --red:#f87171;--red-dim:rgba(248,113,113,0.12);
  --yellow:#fbbf24;
  --nav-w:64px;
}
body.light-mode{
  --black:#F8FAFC;--black2:#FFFFFF;--black3:#F1F5F9;
  --surface:rgba(255,255,255,0.95);--surface2:#FFFFFF;--surface3:#F1F5F9;
  --border:rgba(15,23,42,0.08);--border2:rgba(15,23,42,0.18);
  --text:#0F172A;--text2:#0891B2;--text3:#64748B;
  --gold:#0891B2;--gold2:#06B6D4;--gold3:#0E7490;
  --gold-dim:rgba(8,145,178,0.1);--gold-dim2:rgba(8,145,178,0.06);
  --gold-glow:0 4px 14px rgba(8,145,178,0.15);
  --green:#16A34A;--green-dim:rgba(22,163,74,0.1);
  --red:#DC2626;--red-dim:rgba(220,38,38,0.1);
  --yellow:#CA8A04;
}
html,body{height:100%;background:var(--black);transition:background .3s,color .3s}
body{font-family:'Inter','Vazirmatn',sans-serif;color:var(--text);display:flex;min-height:100vh;overflow-x:hidden}
body[dir="rtl"]{direction:rtl;text-align:right}
::-webkit-scrollbar{width:4px}::-webkit-scrollbar-thumb{background:rgba(59,130,246,0.2);border-radius:4px}
.bg-fixed{position:fixed;inset:0;z-index:0;pointer-events:none;overflow:hidden;
  background:
    radial-gradient(ellipse 80% 55% at 5% 15%,rgba(37,99,235,0.4),transparent 50%),
    radial-gradient(ellipse 55% 45% at 95% 5%,rgba(59,130,246,0.28),transparent 45%),
    radial-gradient(ellipse 65% 50% at 75% 90%,rgba(29,78,216,0.32),transparent 50%),
    radial-gradient(ellipse 45% 35% at 15% 85%,rgba(96,165,250,0.18),transparent 45%),
    linear-gradient(165deg,#060b16 0%,#0a1628 45%,#0c1a30 100%)}
.bg-fixed::before{content:"";position:absolute;width:480px;height:480px;border-radius:50%;
  top:-100px;left:-80px;background:radial-gradient(circle,rgba(59,130,246,0.45),transparent 68%);
  filter:blur(50px);animation:orbFloat 14s ease-in-out infinite}
.bg-fixed::after{content:"";position:absolute;width:400px;height:400px;border-radius:50%;
  bottom:-60px;right:-50px;background:radial-gradient(circle,rgba(37,99,235,0.38),transparent 68%);
  filter:blur(55px);animation:orbFloat 18s ease-in-out infinite reverse}
@keyframes orbFloat{0%,100%{transform:translate(0,0) scale(1)}50%{transform:translate(40px,25px) scale(1.1)}}
.light-mode .bg-fixed{background:none}
.light-mode .bg-fixed::before,.light-mode .bg-fixed::after{display:none}
.grid-fixed{position:fixed;inset:0;z-index:0;pointer-events:none;opacity:0.35;
  background-image:linear-gradient(rgba(96,165,250,0.05) 1px,transparent 1px),
                   linear-gradient(90deg,rgba(96,165,250,0.05) 1px,transparent 1px);
  background-size:56px 56px}
  .panel-stars{position:fixed;inset:0;pointer-events:none;z-index:0;overflow:hidden}
.panel-stars .ps{position:absolute;border-radius:50%;background:#fff;
  box-shadow:0 0 6px rgba(147,197,253,0.9),0 0 12px rgba(59,130,246,0.6);
  animation:panelStarBlink 3s ease-in-out infinite}
@keyframes panelStarBlink{
  0%,100%{opacity:0.15;transform:scale(0.85)}
  50%{opacity:0.9;transform:scale(1.15)}
}
.light-mode .grid-fixed{opacity:.25}

/* Sidebar */
.sidebar{position:fixed;left:10px;top:90px;width:var(--nav-w);height:auto;max-height:calc(100vh - 106px);background:rgba(10,18,35,0.55);
  border-radius:22px;border:1px solid rgba(96,165,250,0.15);display:flex;flex-direction:column;z-index:100;
  transition:all .3s cubic-bezier(.4,0,.2,1);backdrop-filter:blur(24px);-webkit-backdrop-filter:blur(24px);
  box-shadow:0 8px 32px rgba(0,0,0,0.35);overflow-y:auto;overflow-x:hidden}
.sb-theme-top{display:flex;justify-content:center;padding:14px 0;flex-shrink:0}
.sb-theme-top .theme-toggle{font-size:14px;padding:0;margin:0;border-radius:0;background:transparent;border:none;color:var(--text);cursor:pointer;transition:transform .2s;box-shadow:none}
.sb-theme-top .theme-toggle:hover{background:transparent;border:none;box-shadow:none;transform:scale(1.15)}
.sb-brand{padding:16px 0;display:flex;flex-direction:column;align-items:center;gap:2px;
  border-bottom:1px solid var(--border);flex-shrink:0}
.sb-hat{filter:drop-shadow(0 0 10px rgba(59,130,246,.5));transition:filter .3s}
.sb-hat:hover{filter:drop-shadow(0 0 18px rgba(59,130,246,.9))}
.sb-title{font-family:'Cinzel',serif;font-size:8px;letter-spacing:.18em;color:rgba(59,130,246,.6);
  text-transform:uppercase;white-space:nowrap;overflow:hidden}
.sb-nav{flex:1;display:flex;flex-direction:column;justify-content:flex-start;padding:12px 8px;
  gap:2px}
.nav-item{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;
  padding:10px 6px;border-radius:12px;color:var(--text3);cursor:pointer;
  transition:all .2s cubic-bezier(.4,0,.2,1);border:1px solid transparent;position:relative;
  overflow:hidden;text-decoration:none;background:none;width:100%;font-family:inherit}
.nav-item::before{content:'';position:absolute;inset:0;border-radius:12px;
  background:linear-gradient(135deg,var(--gold-dim),transparent);opacity:0;transition:opacity .2s}
.nav-item:hover{color:var(--gold);border-color:rgba(59,130,246,.12)}
.nav-item:hover::before{opacity:1}
.nav-item.active{color:#fff;border-color:rgba(59,130,246,.4);background:linear-gradient(135deg,rgba(59,130,246,0.45),rgba(37,99,235,0.35));
  box-shadow:0 0 20px rgba(59,130,246,.25),inset 0 1px 0 rgba(255,255,255,.1)}
.nav-item.active::before{opacity:1}
.nav-icon{width:18px;height:18px;flex-shrink:0;transition:transform .2s}
.nav-item:hover .nav-icon,.nav-item.active .nav-icon{transform:scale(1.1)}
.nav-label{font-size:8.5px;font-weight:600;letter-spacing:.05em;white-space:nowrap;overflow:hidden}
.nav-badge{position:absolute;top:5px;right:5px;background:var(--gold);color:#000;font-size:8px;
  font-weight:800;min-width:14px;height:14px;border-radius:7px;display:flex;align-items:center;
  justify-content:center;padding:0 3px}
.sb-bottom{display:none !important}
.lang-row{display:flex;gap:4px}
.lang-btn{flex:1;padding:5px 2px;border:1px solid var(--border);border-radius:7px;background:none;
  color:var(--text3);font-size:9px;font-weight:700;cursor:pointer;transition:all .2s;
  font-family:inherit;letter-spacing:.05em}
.lang-btn.active{background:var(--gold-dim);border-color:var(--gold);color:var(--gold)}
.lang-btn:hover:not(.active){border-color:rgba(59,130,246,.15);color:rgba(59,130,246,.5)}
.logout-float{position:fixed;left:10px;top:calc(60px + 500px);width:var(--nav-w);
  display:flex;align-items:center;justify-content:center;gap:4px;
  padding:10px 6px;border-radius:14px;
  border:1px solid rgba(248,113,113,0.25);background:rgba(248,113,113,0.08);
  color:rgba(248,113,113,0.8);cursor:pointer;transition:all .2s;
  font-size:10px;font-weight:600;font-family:inherit;z-index:100}
.logout-float:hover{background:rgba(248,113,113,0.18);border-color:rgba(248,113,113,0.5);color:var(--red)}
.logout-float svg{flex-shrink:0}
.logout-btn{display:flex;align-items:center;justify-content:center;padding:7px;
  border:1px solid rgba(248,113,113,.15);border-radius:8px;background:rgba(248,113,113,.06);
  color:rgba(248,113,113,.6);cursor:pointer;transition:all .2s;font-size:10px;gap:4px;
  font-weight:600;font-family:inherit}
.logout-btn:hover{background:rgba(248,113,113,.12);border-color:rgba(248,113,113,.3);color:var(--red)}
.theme-toggle{background:transparent;border:1px solid var(--border);color:var(--text3);
  border-radius:7px;padding:4px;cursor:pointer;display:flex;align-items:center;justify-content:center;
  transition:all .2s}
.theme-toggle:hover{background:var(--surface3);color:var(--gold);border-color:var(--gold)}

/* Social links in sidebar */
.sb-social{display:flex;gap:4px;margin-bottom:2px}
.sb-social-btn{flex:1;display:flex;align-items:center;justify-content:center;padding:7px 4px;
  border:1px solid var(--border);border-radius:8px;color:var(--text3);cursor:pointer;
  transition:all .2s;text-decoration:none;background:none}
.sb-social-btn:hover{border-color:var(--border2);color:var(--gold);background:var(--gold-dim);
  box-shadow:0 0 10px rgba(59,130,246,0.1)}
.sb-social-btn svg{width:14px;height:14px}
.mob-social{display:none;gap:8px;align-items:center}
.mob-social .sb-social-btn{padding:7px}
.mob-social .sb-social-btn svg{width:16px;height:16px}

/* Main */
.main{margin-left:calc(var(--nav-w) + 20px);flex:1;padding:24px 28px 48px;min-height:100vh;position:relative;z-index:1}
.page{display:none;animation:pgIn .35s ease}
.page.active{display:block}
@keyframes pgIn{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
.page-header{margin-bottom:20px;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:10px}
.page-title{font-family:'Cinzel',serif;font-size:16px;font-weight:700;color:var(--text);letter-spacing:.04em}
.page-sub{font-size:11px;color:var(--text3);margin-top:3px;letter-spacing:.02em}
.stats-row{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:14px}
/* DASHBOARD NEW LAYOUT */
.dash-stats{display:grid;grid-template-columns:1fr 280px;gap:14px;margin-bottom:14px;align-items:center}
.dash-info-card{background:var(--surface2);border:1px solid var(--border);border-radius:14px;
  padding:20px;display:flex;align-items:center;justify-content:space-around;gap:12px;
  box-shadow:0 4px 24px rgba(0,0,0,0.25),inset 0 1px 0 rgba(255,255,255,0.05)}
.dash-info-item{flex:1;text-align:center}
.di-label{font-size:11px;color:var(--text3);font-weight:600;margin-bottom:6px;letter-spacing:.03em}
.di-val{font-size:22px;font-weight:800;color:var(--text);letter-spacing:-.02em}
.dash-info-divider{width:1px;height:40px;background:var(--border)}
.dash-circles{display:flex;align-items:center;justify-content:center;gap:18px}
.circle-stat{position:relative;width:95px;height:95px}
.circle-stat svg{width:100%;height:100%;transform:rotate(-90deg)}
.cs-bg{fill:none;stroke:rgba(96,165,250,0.1);stroke-width:8}
.cs-fill{fill:none;stroke-width:8;stroke-linecap:round;
  stroke-dasharray:264;stroke-dashoffset:264;
  transition:stroke-dashoffset .8s ease;
  filter:drop-shadow(0 0 6px currentColor)}
.circle-center{position:absolute;inset:0;display:flex;flex-direction:column;
  align-items:center;justify-content:center;gap:2px}
.circle-val{font-size:16px;font-weight:800;color:var(--text)}
.circle-label{font-size:10px;font-weight:700;color:var(--text3);letter-spacing:.5px}
.stat-card{background:rgba(18,32,58,0.5);border:1px solid rgba(96,165,250,0.18);border-radius:16px;
  padding:16px;position:relative;overflow:hidden;transition:all .25s;animation:cIn .5s ease both;
  backdrop-filter:blur(16px);-webkit-backdrop-filter:blur(16px);
  box-shadow:0 4px 24px rgba(0,0,0,0.25),inset 0 1px 0 rgba(255,255,255,0.05)}
.stat-card::before{content:'';position:absolute;top:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent,rgba(59,130,246,0.4),transparent)}
.light-mode .stat-card::before{display:none}
.stat-card:hover{border-color:var(--border2);transform:translateY(-2px);box-shadow:var(--gold-glow)}
@keyframes cIn{from{opacity:0;transform:translateY(12px)}to{opacity:1;transform:none}}
.stat-label{font-size:9.5px;color:var(--text3);font-weight:700;text-transform:uppercase;letter-spacing:.08em;margin-bottom:8px}
.stat-val{font-size:20px;font-weight:700;color:var(--text);letter-spacing:-.02em}
.stat-unit{font-size:11px;font-weight:400;color:var(--text3)}
.card{background:rgba(18,32,58,0.5);border:1px solid rgba(96,165,250,0.18);border-radius:16px;padding:16px;
  margin-bottom:10px;position:relative;overflow:hidden;transition:all .25s;animation:cIn .5s ease both;
  backdrop-filter:blur(16px);-webkit-backdrop-filter:blur(16px);
  box-shadow:0 4px 24px rgba(0,0,0,0.25),inset 0 1px 0 rgba(255,255,255,0.05)}
.card::before{content:'';position:absolute;top:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent,rgba(59,130,246,0.2),transparent)}
.light-mode .card::before{display:none}
.card-hd{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}
.card-title{font-size:12px;font-weight:600;color:var(--text);display:flex;align-items:center;gap:6px}
.chart-container{height:170px;width:100%}
.btn{font-family:inherit;font-size:11.5px;font-weight:700;border-radius:8px;padding:7px 14px;
  cursor:pointer;display:inline-flex;align-items:center;gap:5px;border:none;transition:all .2s;letter-spacing:.03em}
.btn-gold{background:linear-gradient(135deg,#3b82f6,#60a5fa);color:#fff;box-shadow:0 0 16px rgba(59,130,246,.25)}
.btn-gold:hover{filter:brightness(1.1);transform:translateY(-1px);box-shadow:0 0 24px rgba(59,130,246,.4)}
.btn-ghost{background:var(--surface3);color:var(--text);border:1px solid var(--border)}
.btn-danger{background:var(--red-dim);color:var(--red);border:1px solid rgba(248,113,113,.15)}
.btn-sm{padding:4px 9px;font-size:10.5px}
.grid-2{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.tbl-wrap{overflow-x:auto}
.tbl{width:100%;border-collapse:collapse}
.tbl th{text-align:left;font-size:9.5px;font-weight:700;color:var(--text3);padding:9px 11px;
  text-transform:uppercase;letter-spacing:.06em;border-bottom:1px solid var(--border);background:var(--surface3)}
.tbl td{padding:9px 11px;border-bottom:1px solid var(--border);font-size:12.5px;vertical-align:middle}
.tag{display:inline-flex;align-items:center;padding:2px 7px;border-radius:4px;font-size:9px;
  font-weight:800;letter-spacing:.05em;text-transform:uppercase}
.tag-vless{background:var(--gold-dim);color:var(--gold);border:1px solid var(--border)}
.tag-port{background:rgba(167,139,250,.1);color:#a78bfa;border:1px solid rgba(167,139,250,.2)}
.tag-on{background:var(--green-dim);color:var(--green);border:1px solid rgba(74,222,128,.2)}
.tag-off{background:var(--red-dim);color:var(--red);border:1px solid rgba(248,113,113,.2)}
.pill{display:flex;align-items:center;gap:7px;font-size:11px}
.pill-used{color:var(--text);font-weight:600}
.pill-bar{flex:1;height:4px;background:var(--border);border-radius:2px;min-width:40px}
.pill-fill{height:100%;border-radius:2px;transition:width .4s}
.pill-lim{color:var(--text3);font-size:10px}
.toggle{width:32px;height:17px;border-radius:9px;background:var(--surface3);position:relative;
  cursor:pointer;transition:all .28s;border:1px solid var(--border);flex-shrink:0}
.toggle::after{content:'';position:absolute;width:11px;height:11px;border-radius:50%;
  background:var(--text3);top:2px;left:2px;transition:all .28s cubic-bezier(.4,0,.2,1)}
.toggle.on{background:var(--green);border-color:var(--green);box-shadow:0 0 10px rgba(74,222,128,.3)}
.toggle.on::after{left:17px;background:#fff}
.sys-bar{height:6px;background:var(--border);border-radius:3px;overflow:hidden}
.sys-fill{height:100%;border-radius:3px;transition:width .4s}
.sl-item{display:flex;align-items:center;justify-content:space-between;padding:10px 0;border-bottom:1px solid var(--border)}
.sl-k{color:var(--text3);font-size:11.5px}
.sl-v{color:var(--text);font-weight:600;font-size:11.5px}
.ip-picks{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:5px;margin:3px 0}
.ip-picks button{padding:7px 0;background:var(--surface3);color:inherit;border:1px solid var(--border);border-radius:9px;cursor:pointer;font:inherit;font-weight:bold}
.ip-picks button[aria-pressed=true],.ip-picks button:hover{background:var(--gold-dim);border-color:var(--gold);color:var(--gold)}
.ip-field small{font-size:11px;opacity:.8;line-height:1.65}
.ki-cell b.ip-ok{color:#20b486}.ki-cell b.ip-warn{color:#df9c19}
.fg{display:flex;flex-direction:column;gap:4px;margin-bottom:11px}
.fl{font-size:9.5px;font-weight:700;color:var(--text2);text-transform:uppercase;letter-spacing:.08em}
.fi,.fs{padding:8px 12px;border-radius:8px;border:1px solid var(--border);font-family:inherit;
  font-size:12.5px;outline:none;color:var(--text);background:var(--surface);transition:all .2s}
.fi:focus,.fs:focus{border-color:var(--gold);box-shadow:0 0 0 3px rgba(59,130,246,.08)}
.fr{display:flex;gap:8px;flex-wrap:wrap;align-items:flex-end}
.fr .fg{margin-bottom:0;flex:1;min-width:90px}
.act-btn{font-family:inherit;font-size:9.5px;font-weight:700;border-radius:6px;padding:4px 8px;
  cursor:pointer;display:inline-flex;align-items:center;gap:3px;border:1px solid;transition:all .18s}
.act-copy{background:var(--gold-dim);color:var(--gold);border-color:var(--border)}
.act-sub{background:var(--green-dim);color:var(--green);border-color:rgba(74,222,128,.2)}
.act-qr{background:rgba(167,139,250,.1);color:#a78bfa;border-color:rgba(167,139,250,.2)}
.act-edit{background:rgba(251,191,36,.08);color:var(--yellow);border-color:rgba(251,191,36,.2)}
.act-del{background:var(--red-dim);color:var(--red);border-color:rgba(248,113,113,.18)}
.toast{position:fixed;bottom:20px;left:50%;transform:translateX(-50%) translateY(16px);
  background:var(--surface);color:var(--gold);border:1px solid var(--border2);border-radius:10px;
  padding:12px 20px;font-size:13px;font-weight:600;opacity:0;transition:all .3s;z-index:999;
  backdrop-filter:blur(24px);box-shadow:var(--gold-glow)}
.toast.show{opacity:1;transform:translateX(-50%) translateY(0)}
.mo{position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:200;display:none;
  align-items:center;justify-content:center;backdrop-filter:blur(8px)}
.mo.show{display:flex}
.mo-box{background:rgba(15,28,52,0.7);border:1px solid rgba(96,165,250,0.25);border-radius:18px;padding:24px;
  width:100%;max-width:460px;position:relative;box-shadow:var(--gold-glow);
  backdrop-filter:blur(24px);-webkit-backdrop-filter:blur(24px);
  transform:scale(.92);opacity:0;transform:scale(.92);opacity:0;transition:all .38s cubic-bezier(.34,1.56,.64,1);max-height:90vh;overflow-y:auto}
.mo.show .mo-box{transform:scale(1);opacity:1}
.mo-title{font-family:'Cinzel',serif;font-size:14px;font-weight:700;margin-bottom:16px;
  color:var(--gold);letter-spacing:.06em}
.mo-close{position:absolute;top:14px;right:14px;background:var(--surface3);border:1px solid var(--border);
  color:var(--text3);width:30px;height:30px;border-radius:7px;cursor:pointer;display:flex;
  align-items:center;justify-content:center;font-size:14px}
.qr-box{text-align:center;padding:20px;background:var(--surface3);border-radius:12px;
  border:1px solid var(--border);margin-top:12px}
.qr-box img{max-width:200px;border-radius:8px;border:3px solid var(--border);box-shadow:var(--gold-glow)}
.tb{display:flex;align-items:center;gap:7px;margin-bottom:14px;flex-wrap:wrap}
.search-wrap{flex:1;min-width:160px;position:relative}
.search-wrap svg{position:absolute;left:12px;top:50%;transform:translateY(-50%);color:var(--text3)}
.search-wrap input{width:100%;padding:9px 12px 9px 34px;background:var(--surface2);
  border:1px solid var(--border);border-radius:8px;color:var(--text);font-size:13px;
  font-family:inherit;outline:none}
.search-wrap input:focus{border-color:var(--gold)}
.filter-chips{display:flex;gap:3px;padding:3px;background:var(--surface2);border:1px solid var(--border);border-radius:8px}
.chip{padding:7px 12px;border-radius:6px;font-size:11.5px;font-weight:700;color:var(--text3);
  cursor:pointer;border:none;background:none;transition:all .18s;font-family:inherit}
.chip.active{background:var(--gold);color:#fff}
/* Desktop cards - shown on wide screens */
.d-cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(320px,1fr));gap:14px;padding:14px}
.d-card{background:rgba(18,32,58,0.55);border:1px solid rgba(96,165,250,0.18);border-radius:18px;
  padding:18px;display:flex;flex-direction:column;gap:12px;position:relative;overflow:hidden;
  transition:all .25s;backdrop-filter:blur(16px);-webkit-backdrop-filter:blur(16px);
  box-shadow:0 4px 24px rgba(0,0,0,0.25),inset 0 1px 0 rgba(255,255,255,0.05)}
.d-card::before{content:'';position:absolute;top:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent,rgba(59,130,246,0.35),transparent)}
.d-card:hover{border-color:rgba(96,165,250,0.4);transform:translateY(-2px);
  box-shadow:0 8px 32px rgba(59,130,246,0.15),inset 0 1px 0 rgba(255,255,255,0.08)}
.d-card-hd{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.d-card-idx{color:var(--text3);font-size:11px;font-weight:700}
.d-card-name{font-size:14px;font-weight:700;color:var(--text);flex:1;min-width:0;
  overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.d-card-usage{display:flex;align-items:center;gap:10px;font-size:12px;color:var(--text2)}
.d-card-usage .val{font-weight:700;color:var(--text)}
.d-card-usage .bar{flex:1;height:5px;background:rgba(96,165,250,0.12);border-radius:3px;overflow:hidden}
.d-card-usage .fill{height:100%;border-radius:3px;transition:width .4s}
.d-card-usage .lim{color:var(--text3);font-size:11px;font-weight:600}
.d-card-info{display:flex;align-items:center;justify-content:space-between;gap:10px;font-size:11.5px;color:var(--text3)}
.d-card-info .item{display:flex;align-items:center;gap:5px}
.d-card-actions{display:flex;gap:6px;flex-wrap:wrap;padding-top:6px;border-top:1px solid rgba(96,165,250,0.1)}
@media(max-width:768px){.d-cards{display:none !important}}
.m-cards{display:none;flex-direction:column;gap:12px}
.m-card{border:1px solid var(--border);border-radius:12px;padding:16px;background:var(--surface2)}
.m-card-hd{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px}
.m-card-acts{display:flex;gap:6px;flex-wrap:wrap;margin-top:12px}
.empty{text-align:center;padding:36px;color:var(--text3)}
.mob-hd{display:none;position:fixed;top:0;left:0;right:0;background:rgba(10,18,35,0.6);
  border-bottom:1px solid rgba(96,165,250,0.15);z-index:90;align-items:center;justify-content:space-between;
  backdrop-filter:blur(24px);-webkit-backdrop-filter:blur(24px)}
.mob-tl-group{display:flex;gap:10px;align-items:center;flex-direction:row}
.logout-mob{display:none;color:var(--red) !important}
.logout-mob:hover{background:var(--red-dim) !important;border-color:rgba(248,113,113,.3) !important}
.alerts-box{background:rgba(248,113,113,.08);border:1px dashed rgba(248,113,113,.3);
  border-radius:12px;padding:14px;margin-bottom:14px;display:none}
.alerts-title{color:var(--red);font-size:12.5px;font-weight:700;margin-bottom:8px;
  display:flex;align-items:center;gap:6px}
.alert-item{font-size:12px;margin-bottom:4px;color:var(--text);display:flex;justify-content:space-between}
.live-logs-container{background:#000;border:1px solid var(--border);border-radius:8px;padding:12px;
  font-family:monospace;font-size:11px;color:#3b82f6;height:200px;overflow-y:auto;white-space:pre-wrap}
/* Login only | matte black, emerald above, violet below */
#login-page{
  --mint:0,235,151;--violet:151,69,255;
  --text:#f6f6f8;--text2:#c3c2ca;--text3:#a8a7b2;--red:#ff909e;
  position:relative;z-index:1;isolation:isolate;min-width:0;min-height:100%;
  background:#08080b;color:var(--text);color-scheme:dark;
}
#login-page .login-stars{position:fixed;inset:0;z-index:0;pointer-events:none;overflow:hidden}
#login-page .ls{
  position:absolute;border-radius:50%;opacity:.30;background:#fff;
  box-shadow:0 0 5px rgba(var(--spark),.76),0 0 11px rgba(var(--spark),.42);
  animation:loginTwinkle 2.5s ease-in-out infinite;
}
@keyframes loginTwinkle{
  0%,100%{opacity:.10;transform:scale(.85)}
  50%{opacity:.48;transform:scale(1.15)}
}
/* Fine, fading arcs from the top right. No extra animation or assets. */
#login-page::before{
  content:"";position:absolute;inset:0;pointer-events:none;z-index:0;
  --pitch:clamp(23px,3.85vmin,44px);
  background:repeating-radial-gradient(circle at 103% -4%,
    transparent 0,rgba(196,210,231,.12) .85px,transparent 1.8px,transparent var(--pitch));
  --fade:radial-gradient(circle farthest-corner at 103% -4%,#000 0%,rgba(0,0,0,.88) 32%,rgba(0,0,0,.38) 61%,transparent 85%);
  -webkit-mask-image:var(--fade);mask-image:var(--fade);
}
#login-page .login-wrap{
  position:relative;display:flex;align-items:center;justify-content:center;
  min-height:100vh;min-height:100dvh;width:100%;padding:24px 18px;overflow:hidden;
}
#login-page .login-wrap::before,#login-page .login-wrap::after{
  content:'';position:absolute;z-index:0;pointer-events:none;border-radius:50%;
  width:clamp(310px,65vmax,1080px);aspect-ratio:1;
  background:radial-gradient(closest-side,rgba(var(--orb),var(--peak)),rgba(var(--orb),var(--mid)) 35%,rgba(var(--orb),.035) 66%,rgba(var(--orb),0) 100%);
  animation:loginDrift 19s ease-in-out infinite alternate;
}
#login-page .login-wrap::before{
  --orb:var(--mint);--peak:.25;--mid:.115;--dx:4%;--dy:3%;
  top:10%;left:8%;translate:-50% -50%;
}
#login-page .login-wrap::after{
  --orb:var(--violet);--peak:.39;--mid:.185;--dx:-4%;--dy:-3%;
  bottom:10%;right:8%;translate:50% 50%;animation-duration:23s;
}
@keyframes loginDrift{
  from{transform:translate(0,0) scale(.98);opacity:.90}
  to{transform:translate(var(--dx),var(--dy)) scale(1.06);opacity:1}
}
#login-page .login-box{
  position:relative;z-index:1;width:100%;max-width:360px;min-width:0;
  padding:34px clamp(22px,7vw,32px) 32px;border:1px solid transparent;border-radius:22px;
  background:
    radial-gradient(ellipse 78% 72% at 0% 0%,rgba(var(--mint),.095),transparent 85%) padding-box,
    radial-gradient(ellipse 82% 76% at 100% 100%,rgba(var(--violet),.16),transparent 85%) padding-box,
    linear-gradient(150deg,#131316,#0e0e12 62%) padding-box,
    linear-gradient(145deg,#316457,#29292f 29%,#24242b 67%,#533977) border-box;
  box-shadow:0 22px 68px #0008,inset 0 1px 0 #ffffff05;
}
#login-page .login-wrap{flex-direction:column;gap:clamp(14px,2.5vh,22px)}
#login-page .karasu-mark{
  position:relative;z-index:1;display:block;flex:none;pointer-events:none;
  width:clamp(96px,15vh,120px);height:auto;
  filter:drop-shadow(-5px -3px 13px rgba(var(--mint),.12)) drop-shadow(5px 7px 14px rgba(var(--violet),.17));
}
@media(max-height:470px){
  #login-page .login-wrap{gap:9px;padding-block:12px}
  #login-page .karasu-mark{width:70px}
}
#login-page .login-logo{text-align:right;margin-bottom:8px}
#login-page .login-title{font-family:'Cinzel',sans-serif;font-size:22px;font-weight:900;letter-spacing:.1em;color:var(--text)}
#login-page .login-sub{font-size:11px;color:var(--text3);margin-top:6px}
#login-page .fg{gap:4px;margin-bottom:10px}
#login-page .fl{text-align:right;font-size:10px;letter-spacing:.08em;margin:0}
#login-page .fi{
  background:#09090c;color:var(--text);border:1px solid #303036;border-radius:12px;
  text-align:right;width:100%;min-width:0;padding:12px 15px;font-size:16px;line-height:20px;caret-color:#66ebbc;
}
#login-page .fi::placeholder{text-align:right;color:#84848f;letter-spacing:.08em;opacity:1}
#login-page .fi:focus{border-color:#49c49c;box-shadow:0 0 0 3px rgba(var(--mint),.09)}
#login-page .fi:-webkit-autofill{-webkit-text-fill-color:var(--text);-webkit-box-shadow:inset 0 0 0 100px #101014}
#login-page .btn-gold{
  min-height:45px;border-radius:12px;background:#f4f4f6;color:#101014;
  font-size:12px;letter-spacing:.08em;box-shadow:0 2px 10px #0002;
}
#login-page .btn-gold:hover{background:#fff;filter:none;box-shadow:0 4px 20px rgba(var(--violet),.14)}
#login-page .btn-gold:focus-visible{outline:2px solid #c8a4ff;outline-offset:4px}
#login-page .btn-gold:active{transform:none}
@media(prefers-reduced-motion:reduce){
  #login-page .ls,#login-page .login-wrap::before,#login-page .login-wrap::after{animation:none}
  #login-page .btn-gold,#login-page .fi{transition:none;transform:none}
}
/* Karasu login controls only */
#login-page .kr-password{position:relative;display:flex;align-items:center;min-width:0}
#login-page #login-pw{padding-left:47px;direction:ltr;text-align:right}
#login-page #login-pw::-ms-reveal{display:none}
#login-page #kr-eye{position:absolute;left:2px;top:50%;transform:translateY(-50%);width:42px;height:42px;display:grid;place-items:center;color:#aaa8b6;background:none;border:0;border-radius:10px;cursor:pointer;transition:color .16s}
#login-page #kr-eye[aria-pressed=true],#login-page #kr-eye:hover{color:#72edc3}
#login-page #kr-eye:focus-visible{outline:2px solid #b598ee;outline-offset:-4px}
#login-page #kr-eye[aria-pressed=false] .kr-slash{display:none}
#login-page #kr-caps{font:500 12px/1.6 'Vazirmatn',sans-serif;color:#f4cc7e;text-align:right;margin-top:2px}
#login-page #login-err{font-family:'Vazirmatn',sans-serif;line-height:1.7}
#login-page #kr-submit:disabled{cursor:wait;opacity:.82;transform:none;filter:none;box-shadow:none}
#login-page #kr-submit[data-locked]{cursor:not-allowed;letter-spacing:0;font-variant-numeric:tabular-nums;background:#ddd6ec}
#login-page #kr-submit[aria-busy=true]::before{content:'';width:14px;height:14px;box-sizing:border-box;border:2px solid #17171b36;border-top-color:#17171b;border-radius:50%;animation:kr-spin .7s linear infinite}
@keyframes kr-spin{to{transform:rotate(1turn)}}
@media(prefers-reduced-motion:reduce){#login-page #kr-submit[aria-busy=true]::before{animation:none}}
/* Notification styles */
.notif-item{display:flex;align-items:flex-start;gap:12px;padding:14px 18px;border-bottom:1px solid var(--border);transition:all .2s}
.notif-item:last-child{border-bottom:none}
.notif-item:hover{background:var(--surface3)}
.notif-item.unseen{background:var(--gold-dim)}
.notif-icon{width:36px;height:36px;border-radius:10px;display:flex;align-items:center;justify-content:center;flex-shrink:0;font-size:18px}
.notif-icon.update{background:rgba(56,189,248,.12);color:#38bdf8}
.notif-icon.quota{background:var(--red-dim);color:var(--red)}
.notif-icon.expiry{background:rgba(251,191,36,.12);color:var(--yellow)}
.notif-icon.info{background:rgba(74,222,128,.12);color:var(--green)}
.notif-body{flex:1;min-width:0}
.notif-title{font-size:13px;font-weight:700;color:var(--text);margin-bottom:2px}
.notif-msg{font-size:11px;color:var(--text3);line-height:1.4}
.notif-time{font-size:10px;color:var(--text3);margin-top:4px}
.notif-link{display:inline-flex;align-items:center;gap:4px;font-size:11px;font-weight:600;color:var(--gold);text-decoration:none;margin-top:4px}
.notif-link:hover{text-decoration:underline}
.notif-dot{width:8px;height:8px;border-radius:50%;background:var(--gold);flex-shrink:0;margin-top:10px}

/* Gold accent on progress fills */
.pill-fill-gold{background:linear-gradient(90deg,var(--gold),var(--gold2))}

@media(max-width:768px){
  .logout-float{display:none !important}
  .sb-theme-top{display:none !important}

  .mob-hd{display:flex;height:65px;padding:0 20px}
  .mob-tl-group .lang-btn{font-size:13px;padding:7px 10px;border-radius:8px}
  .theme-toggle{font-size:18px;padding:7px 10px;border-radius:8px}
  .mob-hd span{font-size:22px !important}
  .sidebar{transform:none !important;width:100% !important;height:78px;top:auto;bottom:0;
    border-right:none;border-top:1px solid var(--border);flex-direction:row;padding:0;
    background:var(--surface);box-shadow:0 -4px 20px rgba(0,0,0,.5)}
  .light-mode .sidebar{box-shadow:0 -4px 20px rgba(0,0,0,.06)}
  .sb-brand,.sb-bottom{display:none !important}
  .sidebar .sb-social{display:none !important}
  .mob-social{display:flex !important}
  .sb-nav{flex-direction:row;width:100%;padding:0;align-items:center;justify-content:space-between;gap:0}
  .nav-item{flex:1;padding:12px 0;border-radius:0}
  .nav-icon{width:24px;height:24px;margin-bottom:5px}
  .nav-label{font-size:10px;letter-spacing:0}
  .nav-badge{top:6px;right:50%;transform:translateX(10px);min-width:18px;height:18px;font-size:10px}
  .logout-mob{display:flex}
  .main{margin-left:0;padding-top:85px;padding-left:18px;padding-right:18px;padding-bottom:100px}
  .page-title{font-size:24px}
  .page-sub{font-size:13px;margin-top:5px}
  .btn{font-size:14px;padding:10px 18px}
  .btn-sm{font-size:12px;padding:8px 14px}
  .stats-row{grid-template-columns:1fr 1fr;gap:14px;margin-bottom:18px}
  .stat-card{padding:22px;border-radius:16px}
  .stat-label{font-size:12px;margin-bottom:12px}
  .stat-val{font-size:26px}
  .stat-unit{font-size:14px}
  .grid-2{grid-template-columns:1fr;gap:14px;margin-bottom:14px}
  .card{padding:22px;border-radius:16px;margin-bottom:14px}
  .card-title{font-size:16px;margin-bottom:16px}
  .chart-container{height:220px;width:100%}
  #cpu-v,#mem-v{font-size:22px !important}
  .sl-k,.sl-v{font-size:14px;padding:14px 0}
  .tbl-wrap{display:none}
  .m-cards{display:flex}
  .m-card{padding:18px;border-radius:14px}
  .m-card-hd span{font-size:16px !important}
  .pill-used{font-size:13px}
  .pill-lim{font-size:12px}
  .m-card-acts .act-btn{font-size:12px;padding:8px 14px;border-radius:8px}
  .mo-box{padding:28px 24px;border-radius:20px}
  .fi,.fs{font-size:16px;padding:12px 16px}
  .fl{font-size:11px;margin-bottom:6px}
}
@media(max-width:460px){.stats-row{grid-template-columns:1fr;gap:14px}}
/* Karasu · interior surfaces. Only after sign-in and only in the dark theme. */
html:not(.login-scene) body:not(.light-mode){
  --black:#08080b;--black2:#101014;--black3:#19191f;
  --surface:#101014;--surface2:rgba(17,17,22,.975);--surface3:#1b1b23;
  --border:#292930;--border2:#41414b;
  --text:#f4f4f6;--text2:#cac9d4;--text3:#a1a1aa;
  --gold:#bc97ff;--gold2:#d6bdff;--gold3:#a875ff;--gold-dim:rgba(168,117,255,.13);
  --gold-glow:0 0 16px rgba(168,117,255,.12);--green:#00e99a;--green-dim:rgba(0,233,154,.105);
  background-color:var(--black);color-scheme:dark;
}
html:not(.login-scene) body:not(.light-mode) .bg-fixed{
  background:radial-gradient(ellipse 55% 61% at 0% 0%,rgba(0,233,154,.10),transparent 86%),
             radial-gradient(ellipse 56% 61% at 100% 100%,rgba(149,70,255,.15),transparent 85%),#08080b;
}
html:not(.login-scene) body:not(.light-mode) .bg-fixed::before,html:not(.login-scene) body:not(.light-mode) .bg-fixed::after{display:none}
html:not(.login-scene) body:not(.light-mode) .grid-fixed{
  opacity:1;
  background-image:linear-gradient(#e0e4eb0b 1px,transparent 1px),
                   linear-gradient(90deg,#e0e4eb0b 1px,transparent 1px);
  background-size:56px 56px;
  -webkit-mask-image:none;mask-image:none;
}
html:not(.login-scene) body:not(.light-mode) .panel-stars{opacity:.28}
html:not(.login-scene) body:not(.light-mode) .panel-stars .ps{box-shadow:0 0 5px #c0aaff77}
html:not(.login-scene) body:not(.light-mode) :is(.sidebar,.mob-hd){background:rgba(15,15,20,.96);border-color:var(--border);box-shadow:0 8px 30px #0003}
html:not(.login-scene) body:not(.light-mode) .nav-item.active{color:#e6d8ff;border-color:#61388d;background:#241933;box-shadow:none}
html:not(.login-scene) body:not(.light-mode) .nav-item.active::before{opacity:0}
html:not(.login-scene) body:not(.light-mode) .nav-item:hover:not(.active){color:var(--gold2);border-color:#413454}
html:not(.login-scene) body:not(.light-mode) .nav-badge{background:var(--gold2);color:#191324}
html:not(.login-scene) body:not(.light-mode) :is(.card,.stat-card,.d-card,.m-card,.dash-info-card,.mo-box){
  background:var(--surface);border-color:var(--border);box-shadow:0 8px 24px #0002,inset 0 1px 0 #ffffff03;
}
html:not(.login-scene) body:not(.light-mode) .dash-info-card{background:radial-gradient(ellipse 50% 240% at 100% 0%,#231932,transparent 82%),#101014}
html:not(.login-scene) body:not(.light-mode) :is(.stat-card,.card,.d-card)::before{background:linear-gradient(90deg,transparent,#d0b5ff16,transparent)}
html:not(.login-scene) body:not(.light-mode) :is(.stat-card,.d-card):hover{border-color:#584073;box-shadow:0 8px 24px #0003}
html:not(.login-scene) body:not(.light-mode) .di-label{font-size:12px;color:var(--text2)}
html:not(.login-scene) body:not(.light-mode) #sv-online{color:var(--green)}
html:not(.login-scene) body:not(.light-mode) .di-val{font-variant-numeric:tabular-nums;direction:ltr}
html:not(.login-scene) body:not(.light-mode) .cs-bg{stroke:#27272f}
html:not(.login-scene) body:not(.light-mode) .cs-fill{filter:none}
html:not(.login-scene) body:not(.light-mode) .page-title{font-family:'Inter','Vazirmatn',sans-serif;font-size:22px;letter-spacing:0}
html:not(.login-scene) body:not(.light-mode) .card-title{font-size:14px}
html:not(.login-scene) body:not(.light-mode) :is(.search-wrap input,.fi,.fs){background:#0b0b10;border-color:var(--border2);color:var(--text)}
html:not(.login-scene) body:not(.light-mode) :is(.search-wrap input,.fi,.fs):focus{border-color:var(--gold);box-shadow:0 0 0 3px var(--gold-dim)}
html:not(.login-scene) body:not(.light-mode) .btn-gold{background:#f4f4f6;color:#101014;box-shadow:none;border-color:transparent}
html:not(.login-scene) body:not(.light-mode) .btn-gold:hover{background:#fff;box-shadow:0 3px 14px #ab8fff1f}
html:not(.login-scene) body:not(.light-mode) :is(.btn-ghost,.chip.active,.tag-port,.tag-vless,.act-copy){color:var(--gold2);background:var(--gold-dim);border-color:#49365d}
html:not(.login-scene) body:not(.light-mode) :is(.toggle.on,.pill-fill,.d-card-usage .fill){background:var(--green)}
html:not(.login-scene) body:not(.light-mode) .theme-toggle{color:var(--gold2);background:var(--gold-dim);border-color:#49365d}
html:not(.login-scene) body:not(.light-mode) .main>div:first-child>img{filter:drop-shadow(0 0 14px #b485ff20)!important}
body .main>div:first-child:has(.kr-logo-fallback){margin:0 0 8px!important;line-height:0}
body .main .kr-logo-fallback{width:80px!important;height:70px!important;object-fit:contain}
@media(max-width:768px){
  html:not(.login-scene) body:not(.light-mode) .sidebar{left:0;border-radius:18px 18px 0 0}
  html:not(.login-scene) body:not(.light-mode) .dash-stats{grid-template-columns:minmax(0,1fr);gap:14px}
  html:not(.login-scene) body:not(.light-mode) .dash-info-card{padding:16px 6px;gap:4px}
  html:not(.login-scene) body:not(.light-mode) .di-label{font-size:11px;letter-spacing:0}
  html:not(.login-scene) body:not(.light-mode) .di-val{font-size:clamp(15px,4.6vw,21px);overflow-wrap:anywhere}
  html:not(.login-scene) body:not(.light-mode) .dash-circles{gap:clamp(16px,11vw,60px)}
  html:not(.login-scene) body:not(.light-mode) .sidebar .sb-nav{overflow-x:auto;scrollbar-width:none;justify-content:flex-start}
  html:not(.login-scene) body:not(.light-mode) .sidebar .nav-item{min-width:48px;flex:1 0 48px}
  html:not(.login-scene) body:not(.light-mode) .sidebar .nav-label{font-size:9px;letter-spacing:0}
  body .main .kr-logo-fallback{height:48px!important;width:60px!important}
  html:not(.login-scene) body:not(.light-mode) .main:has(.kr-logo-fallback) .page-header{margin-bottom:12px}
}
@media(prefers-reduced-motion:reduce){html:not(.login-scene) body:not(.light-mode) .panel-stars .ps{animation:none;opacity:.42}}
/* Karasu • diffuse shadows on individual Inbound cards only. */
html:not(.login-scene) body:not(.light-mode) #page-inbounds .kr-list-shell{overflow:visible!important}
html:not(.login-scene) body:not(.light-mode) #page-inbounds .kr-list-shell::before{display:none}
html:not(.login-scene) body:not(.light-mode) #page-inbounds :is(.d-card,.m-card){
  --kr-base-shadow:0 8px 24px #0002,inset 0 1px 0 #ffffff03;
  border-color:var(--border);box-shadow:var(--kr-base-shadow);
  transition:box-shadow .48s cubic-bezier(.22,.61,.36,1);
}
html:not(.login-scene) body:not(.light-mode) #page-inbounds :is(.d-card,.m-card):hover{transform:none}
html:not(.login-scene) body:not(.light-mode) #page-inbounds :is(.d-card,.m-card):is(.kr-lit,:focus-visible,:has(:focus-visible)){
  box-shadow:var(--kr-base-shadow),-7px -4px 28px -9px rgba(0,235,157,.115),7px 5px 30px -9px rgba(165,94,255,.145);
  transition-duration:.32s;
}
html:not(.login-scene) body:not(.light-mode) #dashboard-page .circle-stat svg{overflow:visible}
html:not(.login-scene) body:not(.light-mode) #dashboard-page .cs-fill{
  filter:drop-shadow(0 0 2px currentColor) drop-shadow(0 0 6px color-mix(in srgb,currentColor 58%,transparent));
  transition:stroke-dashoffset .8s ease,filter .25s ease;
}
html:not(.login-scene) body:not(.light-mode) #dashboard-page .circle-stat.kr-lit .cs-fill{
  filter:drop-shadow(0 0 3px currentColor) drop-shadow(0 0 9px color-mix(in srgb,currentColor 73%,transparent));
}
html:not(.login-scene) body:not(.light-mode) #dashboard-page .circle-val{text-shadow:0 0 10px color-mix(in srgb,currentColor 40%,transparent)}
html:not(.login-scene) body:not(.light-mode) #dashboard-page #sv-online{text-shadow:0 0 14px rgba(0,233,154,.34)}
@supports not (color:color-mix(in srgb,red,blue)){
  html:not(.login-scene) body:not(.light-mode) #dashboard-page .circle-stat .cs-fill{filter:drop-shadow(0 0 4px currentColor)}
}
@media(prefers-reduced-motion:reduce){
  html:not(.login-scene) body:not(.light-mode) #dashboard-page :is(.card,.stat-card,.d-card,.m-card,.dash-info-card,.alerts-box,.cs-fill){transition:none;transform:none;animation:none}
}
/* Karasu: tighter dashboard heading and a soft glow behind the crow only. */
#page-dashboard.active{margin-top:-20px}
#page-dashboard.active > .page-header{margin-bottom:9px}
#page-dashboard .circle-val{direction:ltr;font-variant-numeric:tabular-nums;letter-spacing:-.025em}
#page-dashboard .cs-fill{stroke-dasharray:100;stroke-dashoffset:100;opacity:0}
#page-dashboard .circle-stat{cursor:help;outline-offset:3px;border-radius:50%}
#page-dashboard .dash-circles{position:relative;z-index:2}
#page-dashboard .kr-reading{display:none;position:absolute;z-index:5;top:calc(100% + 5px);width:185px;inset-inline-end:0;color:var(--text);border:1px solid var(--border);background:var(--surface);box-shadow:0 8px 24px #0003;border-radius:12px;font-size:12px;line-height:1.8;padding:9px 11px;text-align:center;pointer-events:none;direction:ltr}
#page-dashboard .circle-stat:first-child .kr-reading{left:50%;right:auto;transform:translateX(-50%)}
#page-dashboard .circle-stat:is(:focus-visible,:focus-within) .kr-reading{display:block}
@media(hover:hover){#page-dashboard .circle-stat:hover .kr-reading{display:block}}
@media(max-width:768px){
 #page-dashboard .dash-stats{grid-template-columns:minmax(0,1fr)}
 #page-dashboard #cpu-v,#page-dashboard #mem-v{font-size:19px!important;line-height:1.3}
 #page-dashboard .circle-stat .kr-reading{width:158px}
 #page-dashboard .circle-stat:first-child .kr-reading{inset-inline-start:0;inset-inline-end:auto;transform:none}
}

@media(max-width:768px){
  #page-dashboard.active{margin-top:-10px}
  #page-dashboard.active > .page-header{margin-bottom:8px}
}
#dashboard-page .main > div:first-child:has(+ #page-dashboard.active) > img[alt="Karasu"]{
  filter:drop-shadow(-5px -3px 11px rgba(37,232,177,.16))
         drop-shadow(5px 4px 13px rgba(174,118,255,.20)) !important;
}
/* Karasu: traffic chart only */
#page-dashboard .kr-traffic{--kd:#28e5ac;--ku:#ba8bff}
.light-mode #page-dashboard .kr-traffic{--kd:#008462;--ku:#7740c6}
#kr-empty[hidden]{display:none!important}
#page-dashboard .kr-down{color:var(--kd)}#page-dashboard .kr-up{color:var(--ku)}
#page-dashboard .kr-traffic{padding:16px 19px;border-radius:16px}
.kr-chart-head,.kr-tabs,.kr-meta,.kr-legend,.kr-legend span,.kr-total{display:flex;align-items:center}
.kr-chart-head,.kr-meta{justify-content:space-between;gap:14px;flex-wrap:wrap}
.kr-chart-head{margin-bottom:10px}
#page-dashboard .kr-chart-head .card-title{font-size:17px;gap:10px;margin:0;line-height:24px}
.kr-chart-head svg{color:var(--kd)}
.kr-tabs{border:1px solid var(--border);border-radius:12px;padding:4px;gap:3px;background:#0002}
.kr-tabs button{cursor:pointer;border:1px solid transparent;background:transparent;border-radius:8px;min-width:66px;padding:5px 10px;font:600 12px/20px Inter,Vazirmatn,sans-serif;color:var(--text3);transition:background .2s,color .2s}
.kr-tabs button:hover{color:var(--text);background:#9289b912}
.kr-tabs button[aria-pressed=true]{background:#b076ff24;border-color:#b076ff49;color:var(--ku)}
.kr-meta{margin-bottom:12px;font-size:13px;color:var(--text2)}
.kr-total{gap:9px}.kr-total b{font:700 17px Inter,Vazirmatn,sans-serif;color:var(--text);direction:ltr}
.kr-legend{gap:20px}.kr-legend span{gap:7px;font-size:12px;font-weight:600}
.kr-legend span::before{content:'';width:15px;height:3px;border-radius:5px;background:currentColor;box-shadow:0 0 8px currentColor}
#page-dashboard .chart-container{position:relative;direction:ltr;height:clamp(146px,calc(100vh - 485px),288px)}
#kr-empty{position:absolute;inset:0;display:grid;place-items:center;pointer-events:none;color:var(--text2);font-size:13px;text-align:center}
#kr-empty span{padding:8px 16px;background:var(--surface);border:1px solid var(--border);border-radius:12px}
@media(max-width:768px){
 #page-dashboard .kr-traffic{padding:15px 13px}
 #page-dashboard .chart-container{height:clamp(150px,20vh,205px)}
}
@media(max-width:640px){
 .kr-chart-head{gap:11px;margin-bottom:11px}.kr-tabs{width:100%}.kr-tabs button{min-width:0;flex:1;padding:5px 0}
 .kr-meta{gap:8px;font-size:11px;margin-bottom:10px}.kr-total{gap:5px}.kr-total b{font-size:14px}
 .kr-legend{gap:10px}.kr-legend span{font-size:11px;gap:5px}.kr-legend span::before{width:9px}
}
/* Karasu 03: angular navigation; retain the original button geometry. */
html:not(.login-scene) body:not(.light-mode) #sb .nav-item:not(.active):not(.logout-mob):not(:hover) .nav-icon{color:#babac9}
html:not(.login-scene) body:not(.light-mode) #sb .nav-item.active{background:#12342e;border-color:#1d7560;color:#57e6c2;box-shadow:none}
html:not(.login-scene) body:not(.light-mode) #sb .nav-item:not(.logout-mob):is(:hover,:focus-visible) .nav-icon{color:#57e6c2}
body.light-mode #sb .nav-item.active{background:#dcf7ef;border-color:#82cbb8;color:#00634e;box-shadow:none}
body.light-mode #sb .nav-item.active::before{opacity:0}
#sb .nav-item.logout-mob .nav-icon,.logout-float svg{color:var(--red)}
/* Karasu 04 – Inbounds */
#page-inbounds{--ki-copy:#47e9b9;--ki-sub:#c6a3ff;--ki-qr:#65caff;--ki-edit:#ffbf69;--ki-danger:#ff8b96;--ki-low:#17d9a1;--ki-track:#242630;--ki-ink:#c0bfce}
body.light-mode #page-inbounds{--ki-copy:#007754;--ki-sub:#7235bd;--ki-qr:#0066a4;--ki-edit:#914800;--ki-danger:#bd2340;--ki-low:#00966b;--ki-track:#e5e8f0;--ki-ink:#57536b}
#page-inbounds .page-title,.ki-head,.ki-identity,.ki-switch,.ki-line,.ki-cell,.ki-label,.ki-action{display:flex;align-items:center}
#page-inbounds .page-title{gap:10px}
#ki-count{font-size:13px;color:var(--ki-sub);padding:2px 10px;line-height:21px;letter-spacing:0;border-radius:8px;background:#af78fb20;font-weight:700}
#page-inbounds .tb{margin:0 0 18px;gap:10px}
#page-inbounds .tb input{font-size:13px;height:41px;border-radius:10px}
#page-inbounds .chip{font-size:12px}
#page-inbounds .kr-list-shell{overflow:visible!important;container-type:inline-size}
#page-inbounds .kr-list-shell::before{display:none}
#page-inbounds #dcards{display:grid!important;grid-template-columns:minmax(0,1fr);padding:0;gap:16px}
@container (min-width:730px){#page-inbounds #dcards{grid-template-columns:repeat(2,minmax(0,1fr))}}
@container (min-width:1110px){#page-inbounds #dcards:has(>:nth-child(3)){grid-template-columns:repeat(3,minmax(0,1fr))}}
#page-inbounds .ki-card{display:flex;flex-direction:column;container-type:inline-size;gap:0;position:relative;min-width:0;overflow:visible;isolation:isolate;padding:18px clamp(14px,1.45vw,22px) 16px;border:1px solid var(--border);border-radius:18px;background:linear-gradient(200deg,#ae76ff0a,transparent 40%),var(--surface);color:var(--text);font-size:13px;transform:none;box-shadow:0 6px 18px #14122b0a}
#page-inbounds .ki-card::before{display:none}
#page-inbounds .ki-card:has(.ki-pop:not([hidden])){z-index:5}
.ki-head,.ki-line,.ki-cell{justify-content:space-between;gap:8px}
.ki-head{min-height:30px}
.ki-identity{min-width:0;gap:9px}
.ki-index{color:var(--text3);font-size:12px;font-weight:600}
.ki-name{min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-size:17px;line-height:28px;font-weight:700}
.ki-proto{white-space:nowrap;font:700 10px/16px Inter,Vazirmatn,sans-serif;padding:1px 6px;letter-spacing:.2px;border-radius:6px;color:var(--ki-sub);background:#b783ff15;border:1px solid #c697ff35}
.ki-switch{flex-shrink:0;gap:7px;color:var(--text3);font-size:12px;font-weight:600;white-space:nowrap}
.ki-switch:has(.on){color:var(--ki-copy)}
.ki-line{margin:16px 0 8px}
.ki-label{gap:6px;font-size:13px;color:var(--ki-ink);white-space:nowrap}
.ki-card svg{display:block;width:15px;height:15px;overflow:visible;flex:none}
.ki-label svg{color:var(--text3)}
.ki-num,.ki-cell b{font-variant-numeric:tabular-nums;white-space:nowrap;font-size:14px;font-weight:700}
.ki-num small{font-size:13px;font-weight:500;color:var(--ki-ink)}
.ki-bar{border-radius:8px;height:5px;background:var(--ki-track);overflow:hidden}
.ki-bar i{display:block;height:100%;border-radius:inherit;background:var(--ki-low)}
.ki-bar[data-level=warn] i{background:#f5ab44}.ki-bar[data-level=high] i{background:#fa687d}
.ki-bar[data-level=free]{background:repeating-linear-gradient(120deg,var(--ki-track) 0 4px,transparent 4px 8px),#9691ab20}
.ki-info{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));padding:17px 0 15px;line-height:22px}
.ki-cell:first-child{padding-inline-end:14px;border-inline-end:1px solid var(--border)}.ki-cell:last-child{padding-inline-start:14px}
.ki-cell b{font-size:13px;font-weight:600}.ki-cell b.ki-alert{color:var(--ki-danger)}
.ki-actions{display:grid;grid-template-columns:repeat(4,minmax(0,1fr)) 36px;gap:7px;border-top:1px solid var(--border);padding-top:14px;position:relative}
.ki-action{cursor:pointer;justify-content:center;gap:6px;min-height:36px;min-width:0;padding:0 3px;white-space:nowrap;font:600 12px/18px Inter,Vazirmatn,sans-serif;border:1px solid var(--border);color:var(--tone);background:transparent;background:linear-gradient(160deg,color-mix(in srgb,var(--tone) 15%,transparent),color-mix(in srgb,var(--tone) 6%,transparent));border-color:color-mix(in srgb,var(--tone) 24%,transparent);border-radius:9px;transition:background-color .16s,border-color .16s,box-shadow .16s}
.ki-action:hover,.ki-action[aria-expanded=true]{background-color:color-mix(in srgb,var(--tone) 11%,transparent);border-color:color-mix(in srgb,var(--tone) 53%,transparent);box-shadow:0 2px 12px color-mix(in srgb,var(--tone) 11%,transparent)}
.ki-card button:focus-visible{outline:2px solid var(--ki-sub);outline-offset:2px}
.ki-copy{--tone:var(--ki-copy)}.ki-sub{--tone:var(--ki-sub)}.ki-qr{--tone:var(--ki-qr)}.ki-edit{--tone:var(--ki-edit)}.ki-more{--tone:var(--ki-ink)}.ki-del{--tone:var(--ki-danger);padding:0 14px}
.ki-pop{position:absolute;inset-inline-end:0;bottom:calc(100% - 6px);padding:5px;border:1px solid var(--border);background:var(--surface);box-shadow:0 5px 26px #0004;border-radius:12px;z-index:2}
.ki-pop[hidden]{display:none}
#mo-edit #et{padding:0 28px;overflow-wrap:anywhere;line-height:1.6;letter-spacing:0;text-align:center}
#mo-edit #en2{font-size:15px;text-align:start}
#mo-edit #en2[aria-invalid=true]{border-color:var(--red)}
#ki-name-note{display:flex;align-items:center;justify-content:space-between;gap:6px;font-size:11px;color:var(--text3);margin-top:5px}
#ki-name-error{color:var(--red);font-size:12px;line-height:1.7}
@container (max-width:372px){
 .ki-actions{gap:5px;grid-template-columns:repeat(4,minmax(0,1fr)) 33px}
 .ki-action{gap:4px;font-size:11px}.ki-action svg{width:13px;height:13px}
 .ki-cell:first-child{padding-inline-end:8px}.ki-cell:last-child{padding-inline-start:8px}
 .ki-cell,.ki-label,.ki-switch,.ki-identity{gap:5px}.ki-cell b,.ki-label{font-size:12px}
 .ki-name{font-size:15px}.ki-proto{font-size:9px;padding:1px 4px}.ki-switch{font-size:11px}
}
@container (max-width:312px){
 .ki-cell{flex-direction:column;gap:3px}.ki-switch span{display:none}.ki-action:not(.ki-more,.ki-del){flex-direction:column;gap:1px;padding:4px 0}
 .ki-index{font-size:10px}.ki-line .ki-label svg{display:none}.ki-num,.ki-num small{font-size:12px}
}
@media(max-width:768px){
 #page-inbounds #dcards{grid-template-columns:minmax(0,1fr)!important;gap:14px}
 #page-inbounds .ki-card{padding:15px 13px 13px}
 .ki-action{min-height:42px}.ki-actions{padding-top:12px}.ki-info{padding:14px 0}
 .ki-switch .toggle::before{content:'';position:absolute;inset:-12px 0}
}
@media(max-width:510px){#page-inbounds .search-wrap{flex-basis:100%}#page-inbounds .filter-chips{width:100%}#page-inbounds .chip{flex:1}}
/* Karasu 06: keep the page pattern visible between the cards. */
#page-inbounds :is(.kr-list-shell,#dcards){background:none!important;box-shadow:none!important;backdrop-filter:none!important;-webkit-backdrop-filter:none!important;border:0;padding:0}
.ki-top-actions{display:flex;gap:9px;align-items:stretch}
.ki-top-actions .btn{justify-content:center;white-space:nowrap}
#ki-refresh{color:var(--ki-copy);background:#19d6a014;box-shadow:inset 0 0 0 1px #11c99359}
#ki-refresh:hover:not(:disabled){background:#19d6a02b;transform:translateY(-1px)}
#ki-refresh:disabled{opacity:.75;cursor:progress}
@keyframes ki-rotate{to{transform:rotate(360deg)}}
@media(prefers-reduced-motion:no-preference){#ki-refresh:disabled svg{animation:ki-rotate 1.2s linear infinite}}
#ki-sync-status{font-size:13px;line-height:1.9;color:var(--ki-copy);margin:-4px 0 14px;overflow-wrap:anywhere}
#ki-sync-status:empty{display:none}#ki-sync-status.warn{color:var(--ki-edit)}
@media(max-width:510px){.ki-top-actions{width:100%}.ki-top-actions .btn{flex:1;padding:10px 6px;font-size:13px}}
</style>
<style>
#mo-add .ka-shell{background:#16161f;border:1px solid #373648;border-radius:24px;overflow:hidden;width:94vw;max-width:904px;box-shadow:0 20px 70px #0007}
#mo-add button,#mo-add input,#mo-add select,#mo-add textarea{color:inherit;font:inherit;min-width:0;padding:8px 12px;border-radius:10px;border:1px solid #373743;background:#101017}
#mo-add button,#mo-add select,#mo-add label[for]{cursor:pointer}
#mo-add button:hover,#mo-add :focus-visible{outline:1px solid #c7a5ff}
#mo-add header,#mo-add footer,#mo-add .row{display:flex;align-items:center;justify-content:space-between}
#mo-add header,#mo-add footer{padding:16px 26px}
#mo-add header{border-bottom:1px solid #30303e}
#mo-add footer{border-top:1px solid #30303e}
#mo-add header b{font-size:19px}
#mo-add small{color:#b2adc5;font-size:12px}
#mo-add header small{margin-right:14px}
#mo-add #close{border:none;background:#242431;font:20px Arial}
#mo-add main{display:grid;grid-template-columns:1fr 305px;gap:28px;padding:24px 26px}
#mo-add section{min-width:0}
#mo-add nav{display:grid;grid-template-columns:1fr 1fr;padding:4px;background:#0e0e16;border-radius:13px;margin-bottom:17px}
#mo-add nav button{border:none;background:transparent;color:#aca8bf}
#mo-add nav button[aria-pressed=true]{background:#2e2842;color:#e2d3ff;font-weight:bold}
#mo-add .wide{width:100%;margin:6px 0}
#mo-add #flags{display:grid;grid-template-columns:repeat(6,1fr);gap:6px;margin:4px 0 14px}
#mo-add #flags button{display:grid;place-items:center;height:35px;padding:3px;background:#20202b;border:1px solid transparent}
#mo-add .grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin:7px 0 13px}
#mo-add .grid button{text-align:right;position:relative;padding:9px 12px;background:#1c1c28}
#mo-add .grid button:after{content:'';position:absolute;top:14px;left:10px;width:10px;height:10px;border-radius:50%;border:1px solid #696779}
#mo-add .grid button[aria-pressed=true]:after{background:#cfacff;box-shadow:inset 0 0 0 2px #302544;border-color:#cfacff}
#mo-add .grid small{display:block}
#mo-add .grid button[aria-pressed=true],#mo-add #flags button[aria-pressed=true],#mo-add .checks input:checked+label{background:#2c2342;border-color:#ad85ff;color:#e3d1ff}
#mo-add .box{display:flex;align-items:center;margin-top:6px;background:#101017;border:1px solid #373743;border-radius:10px;padding:0 9px}
#mo-add .box input,#mo-add .box select{width:100%;border:0;padding:8px 0;background:transparent}
#mo-add .box select{height:42px;width:62px;flex-shrink:0}
#mo-add .box input{font:16px Arial;padding:0;height:42px;-moz-appearance:textfield}
#mo-add .box input::-webkit-inner-spin-button{-webkit-appearance:none}
#mo-add .checks{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:7px}
#mo-add .checks input{position:absolute;padding:0;opacity:0;width:1px;height:1px}
#mo-add .checks label{display:flex;align-items:center;justify-content:space-between;border:1px solid #3c3948;border-radius:10px;padding:12px 14px;font:bold 14px Arial;direction:ltr}
#mo-add .checks label:after{content:'+';color:#aaa5bd}
#mo-add .checks input:checked+label:after{content:'✓';color:#d4b4ff}
#mo-add .checks input:focus-visible+label{outline:2px solid white}
#mo-add aside{border-radius:20px;align-self:center;overflow:hidden;background:linear-gradient(155deg,#503c72,#2a2837 53%,#47365e);padding:1px;box-shadow:0 12px 30px #07060e55}
#mo-add .inner{border-radius:19px;overflow:hidden;background:#101017}
#mo-add .art{position:relative;text-align:center;background:radial-gradient(ellipse at 50% 45%,#3a245e 0%,#1c152e 41%,#101017 75%)}
#mo-add .art>svg{display:block;width:100%}
#mo-add .brand,#mo-add .live{position:absolute;top:17px}
#mo-add .brand{left:17px;font:bold 11px Arial;letter-spacing:2.6px;color:#ebddff}
#mo-add .live{right:17px;top:12px;font-size:11px;color:#c4bed2}
#mo-add .live:before{content:'';display:inline-block;background:#76efc9;box-shadow:0 0 9px #54ffc399;border-radius:50%;width:6px;height:6px;margin-left:6px}
#mo-add .name{margin:-4px 15px 4px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-size:20px;font-weight:bold}
#mo-add #modes{font:600 11px/20px Arial;letter-spacing:1px;color:#cbaaff;display:inline-block;border:1px solid #493561;border-radius:7px;background:#241b36;padding:1px 10px}
#mo-add .stats{padding:16px 18px 11px}
#mo-add .stats .row{height:54px;border-top:1px solid #292732}
#mo-add .stats small{display:flex;align-items:center;color:#c9c5d6}
#mo-add .stats svg{width:29px;height:29px;background:#231d31;padding:6px;color:#c29bfd;border-radius:9px;margin-left:9px}
#mo-add .primary{background:#c6a4ff;color:#1b102c;font-weight:bold;padding:10px 22px;border:none}
#mo-add #cancel{margin-left:9px;background:transparent}
#mo-add #advanced select{display:block;width:100%;margin-top:6px;background:#101017}
#mo-add #port{width:100px;margin-right:15px}
#mo-add #external{accent-color:#be98ff}
#mo-add option{background:#181722}
#mo-add [hidden]{display:none!important}

@media(max-width:800px){#mo-add main{grid-template-columns:1fr;gap:14px;padding:15px}
#mo-add .ka-shell{max-width:560px;margin:10px auto}
#mo-add aside .inner{display:grid;grid-template-columns:40% 60%;direction:ltr;align-items:center}
#mo-add .art{padding:3px 0 8px;min-width:0}
#mo-add .brand,#mo-add .live{display:none}
#mo-add .name{margin:-3px 5px 2px;font-size:13px}
#mo-add .stats{direction:rtl;padding:0 10px}
#mo-add .stats .row{height:42px;font-size:12px}
#mo-add .stats .row:first-child{border:0}
#mo-add .stats small{font-size:11px}
#mo-add .stats svg{width:23px;height:23px;padding:4px;margin-left:5px}
#mo-add #modes{font:10px/15px Arial;letter-spacing:0;padding:0 4px}
#mo-add footer,#mo-add header{padding:12px 15px}
#mo-add footer{position:sticky;bottom:0;background:#16161f}
#mo-add footer small{display:none}
#mo-add footer>div{display:flex;width:100%}
#mo-add .primary{flex:1}
#mo-add .grid{gap:6px}
#mo-add .grid button{padding:7px;font-size:12px}
#mo-add .grid button:after{display:none}
#mo-add .grid small{font-size:11px}
#mo-add .grid label{font-size:12px}
#mo-add .box{padding:0 4px}
#mo-add .box select{width:46px}
#mo-add .box input{font-size:14px}
#mo-add #flags{gap:4px}
#mo-add #advanced .grid{grid-template-columns:1fr 1fr}
#mo-add #advanced label:first-child{grid-column:span 2}
}


#mo-add{top:0;right:0;bottom:0;left:0}
#mo-add .ka-extra label{margin-inline-start:6px}
#mo-add .ka-input button{flex:none}
#mo-add .ka-shell main{scrollbar-color:#533979 transparent}
#mo-add .ka-shell{color:#faf8ff;font:14px/1.65 Inter,Vazirmatn,Tahoma,'Noto Sans Arabic',sans-serif;max-height:96vh;max-height:96dvh;display:flex;flex-direction:column;min-height:0;color-scheme:dark}
#mo-add main{overflow:auto;overscroll-behavior:contain;scrollbar-width:thin;min-height:0}
#mo-add header,#mo-add footer{flex:none}
#mo-add .ka-input{display:flex;align-items:center;gap:6px;background:#101017;border:1px solid #373743;border-radius:10px;padding:0 10px;margin:6px 0}
#mo-add .ka-input input{border:0;flex:1;padding-inline:2px;outline:none}
#mo-add .ka-input:focus-within,#mo-add .box:focus-within{border-color:#bf9cff}
#mo-add #ka-prefix{background:none;border:none;padding:0;display:flex}
.ka-flag{display:inline-block;width:25px;height:auto;vertical-align:middle;border-radius:3px;flex:none;overflow:hidden}
#mo-add #flags .ka-flag{width:27px}
#mo-add .name .ka-flag,.ki-name .ka-flag{margin-inline-end:6px;vertical-align:middle}
#mo-add aside{min-width:0}
#mo-add .stats{direction:inherit}
#mo-add .stats svg{margin:0;margin-inline-end:9px}
#mo-add .ka-variant{padding:10px 0;border-bottom:1px solid #363343;margin-bottom:10px}
#mo-add .ka-variant .fr{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
#mo-add .ka-variant .fg{min-width:0;margin:4px 0}
#mo-add .ka-variant select{width:100%;direction:ltr}
#mo-add .ka-variant .fl{font-size:12px;color:#c9c6dc}
#mo-add #n_external_config{font:13px monospace;resize:vertical;width:100%;direction:ltr}
#mo-add input[type=checkbox]{accent-color:#be98ff}
#mo-add .ka-extra{display:flex;align-items:center;gap:9px;margin:14px 0}
#mo-add #cancel{margin:0;margin-inline-end:9px}
#mo-add #port{margin:0;margin-inline-start:10px;color:#c8c4d8}
#mo-add .primary:disabled{opacity:.6;cursor:wait}
#mo-add .ka-hint{display:none}
#mo-add .ka-plan{text-align:start}
body[dir=ltr] #mo-add .ka-plan:after{right:10px;left:auto}
body[dir=ltr] #mo-add .stats{direction:ltr}
#mo-add .ip-picks button{padding:4px}
@media(max-width:800px){
 #mo-add .stats{direction:rtl}
 #mo-add .ka-hint{display:block;margin:-6px 0 8px}
 #mo-add .ka-variant .fr{grid-template-columns:1fr}
 #mo-add .box input{font-size:16px}
 #mo-add #flags button{height:39px}
 #mo-add .ka-shell{margin:0}
}
@media(max-width:420px){
 #mo-add main{padding:11px}
 #mo-add .box select{width:42px}
 #mo-add .stats svg{margin-inline-end:4px}
 #mo-add nav button{padding-inline:3px}
 #mo-add #flags .ka-flag{width:23px}
}
</style>
<style>
#page-traffic button,#page-traffic input,#page-traffic select{background:#191921;color:inherit;border:1px solid #353440;padding:7px 12px;border-radius:10px;cursor:pointer;font:inherit;font-size:13px;min-width:0}
#page-traffic input{cursor:text}
#page-traffic button:hover,#page-traffic button:focus-visible,#page-traffic select:hover,#page-traffic input:focus{border-color:var(--lav);outline:none}
#page-traffic button{transition:background .2s,border-color .2s}
#page-traffic button:active{transform:translateY(1px)}
#page-traffic header,#page-traffic .row,#page-traffic .brand,#page-traffic .filter,#page-traffic .legend,#page-traffic .tools,#page-traffic .item,#page-traffic .stat,#page-traffic .icon,#page-traffic .edit,#page-traffic .ring,#page-traffic .user,#page-traffic .rank,#page-traffic .pill{display:flex;align-items:center}
#page-traffic header,#page-traffic .row,#page-traffic .legend,#page-traffic .stat{justify-content:space-between}
#page-traffic header{margin-bottom:22px}
#page-traffic h1,#page-traffic h2,#page-traffic p{margin:0}
#page-traffic h1{font-size:23px}
#page-traffic h2{font-size:16px}
#page-traffic small,#page-traffic .muted{font-size:12px;color:var(--muted)}
#page-traffic .brand{direction:ltr;letter-spacing:3px;font:bold 13px Arial}
#page-traffic .brand img{width:48px;margin-right:8px}
#page-traffic .filter .on{background:#302447;color:#e0cbff;border-color:#634a87}
#page-traffic .filter button{padding:5px 11px;background:transparent;border-color:transparent;color:#bbb9cc}
#page-traffic .grid{display:grid;gap:14px}
#page-traffic .tiles{grid-template-columns:repeat(4,1fr);margin-bottom:16px}
#page-traffic .box,#page-traffic .tile{background:var(--ua-card);border:1px solid var(--line);border-radius:17px;padding:18px 21px;min-width:0;text-align:start}
#page-traffic .tile{position:relative;background:linear-gradient(115deg,var(--wash),transparent 57%),#13131b;padding:16px 19px}
#page-traffic .tile.on,#page-traffic .tile:hover{border-color:var(--c)}
#page-traffic .tile b{font-size:25px;line-height:1.4}
#page-traffic .tile span{color:#c9c6d5}
#page-traffic .tile .icon,#page-traffic .icon{height:42px;width:42px;justify-content:center;border-radius:13px;color:var(--c);background:var(--wash);border:1px solid var(--wash)}
#page-traffic svg{width:21px;height:21px;fill:none;stroke:currentColor;stroke-width:1.7;stroke-linejoin:round;stroke-linecap:round}
#page-traffic .graphs{grid-template-columns:1.6fr 1fr;margin-bottom:16px}
#page-traffic .rank{margin-top:14px;font-size:13px}
#page-traffic .rank .n{width:29px;color:#8e8ba1;font-size:12px}
#page-traffic .rank .who{width:106px;text-align:start;white-space:nowrap;text-overflow:ellipsis;overflow:hidden}
#page-traffic .rail{height:10px;background:var(--ua-rail);border-radius:6px;overflow:hidden;flex:1;direction:rtl}
#page-traffic .rail i{display:block;height:100%;border-radius:6px;background:linear-gradient(90deg,#9771ec,#c7a6ff)}
#page-traffic .rank:first-child i{background:linear-gradient(90deg,#34b795,#89f6d5)}
#page-traffic .rank b{width:90px;text-align:end;font-size:12px;direction:ltr}
#page-traffic .ring{position:relative;margin:14px auto 15px;width:156px;height:156px;border-radius:50%;justify-content:center}
#page-traffic .core{width:125px;height:125px;border-radius:50%;background:var(--ua-card);display:grid;place-content:center;text-align:center}
#page-traffic .core strong{font-size:27px;line-height:1.3}
#page-traffic .legend{width:100%;background:none;padding:4px 2px;border:0;color:#dbd9e6}
#page-traffic .dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-left:8px;background:var(--c)}
#page-traffic .legend:hover{color:white;background:#ffffff08}
#page-traffic .legend b{font-weight:500}
#page-traffic .tools>*+*,#page-traffic .filter>*+*,#page-traffic .user>*+*{margin-right:7px}
#page-traffic .filter,#page-traffic .tools{flex-wrap:wrap}
#page-traffic .tools input{width:180px}
#page-traffic .filter{margin:12px 0}
#page-traffic .tools select{max-width:170px}
#page-traffic .line{display:grid;grid-template-columns:1.25fr 1.45fr 1fr 1fr 1fr 62px;align-items:center;gap:16px;border-top:1px solid #262630;padding:12px 0;font-size:13px}
#page-traffic .thead{color:var(--muted);font-size:12px;padding:10px 0}
#page-traffic .user .dot{margin:0 0 0 8px}
#page-traffic .user b{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
#page-traffic .usage .rail{margin-top:5px;height:5px;max-width:170px}
#page-traffic .usage .rail i{background:var(--c)}
#page-traffic .pill{width:max-content;color:var(--c);background:var(--wash);padding:3px 10px;border-radius:8px;font-size:12px}
#page-traffic .edit{padding:6px 10px;justify-content:center;color:#d3b7ff}
#page-traffic .edit svg{width:16px;height:16px}
#page-traffic .reset{color:#c8aeff;border:none;background:transparent}
#page-traffic footer{margin-top:13px;color:#aba7bd;font-size:12px}
#page-traffic .num{font-variant-numeric:tabular-nums}
#page-traffic .warn{color:var(--gold)}
#page-traffic [hidden]{display:none!important}

@media(max-width:960px){#page-traffic .line{gap:9px;grid-template-columns:1fr 1.1fr .85fr .85fr .9fr 46px}
#page-traffic .tools input{width:138px}
#page-traffic .graphs{grid-template-columns:1.4fr 1fr}
#page-traffic .rank .who{width:72px}
#page-traffic .rank b{width:76px}
#page-traffic .tile{padding:12px}
#page-traffic .icon{width:32px!important;height:32px!important}
#page-traffic .tile b{font-size:21px}
#page-traffic .tableHead{flex-wrap:wrap}
#page-traffic .tools{margin:8px 0}
#page-traffic .brand span{display:none}
}
@media(max-width:730px){#page-traffic header{flex-wrap:wrap;margin-bottom:14px}
#page-traffic .tiles{grid-template-columns:1fr 1fr}
#page-traffic .graphs{grid-template-columns:1fr}
#page-traffic .grid{gap:9px}
#page-traffic .box{padding:14px}
#page-traffic .tile span{font-size:12px}
#page-traffic .tile .icon{height:28px!important;width:28px!important}
#page-traffic .icon svg{width:17px}
#page-traffic .tile b{font-size:19px}
#page-traffic .tools{width:100%}
#page-traffic .tools>*{flex:1}
#page-traffic .tools select{max-width:48%}
#page-traffic .line{grid-template-columns:1fr 1fr auto;gap:7px;font-size:12px}
#page-traffic .thead{display:none}
#page-traffic .line>div:nth-child(2){grid-column:1/3;grid-row:2}
#page-traffic .line>div:nth-child(3){grid-row:3;grid-column:1/3}
#page-traffic .line>div:nth-child(4){grid-row:2;grid-column:3}
#page-traffic .line>div:nth-child(5){grid-row:1;grid-column:2}
#page-traffic .line>button{grid-row:1;grid-column:3}
#page-traffic .line>div:nth-child(3):before{content:attr(data-left) ' ';color:#aba7bd}
#page-traffic .filter>*+*{margin:0}
#page-traffic .filter button{padding:5px 8px;font-size:12px}
#page-traffic .usage .rail{max-width:none}
#page-traffic h1{font-size:20px}
#page-traffic .tools input{width:100px}
#page-traffic .rank .who{width:70px}
#page-traffic .rank b{width:72px}
#page-traffic .rank .n{width:22px}
#page-traffic .brand img{margin:0}
#page-traffic footer{line-height:2}
#page-traffic .tableHead .reset{padding:4px}
#page-traffic .tile .icon{flex:none}
}

#page-traffic{--ua-card:#121219;--ua-rail:#252531;--muted:#aaa8bd;--line:#2c2b36;--gold:#ffc275;--lav:#bf9aff;color:#f6f4fb;font:14px/1.7 Inter,Vazirmatn,Tahoma,'Noto Sans Arabic',sans-serif;min-width:0}
#page-traffic header{margin-bottom:19px}
#page-traffic .brand span{display:inline;font:700 18px 'Noto Sans CJK JP','Yu Gothic','Meiryo',sans-serif;letter-spacing:2px}
#page-traffic .brand img{margin-right:8px}
#page-traffic .ua-empty{text-align:center;color:var(--muted);padding:35px 0}
#page-traffic .ua-expired{color:#ff8295}
#page-traffic .ka-flag{width:19px;margin-inline-end:5px}
#page-traffic .user{min-width:0}
#page-traffic .dot{flex:none}
#page-traffic .tile{width:100%;min-width:0}
#page-traffic .line{grid-template-columns:1.15fr 1.6fr 1fr 1fr 1fr 58px}
#page-traffic #ua-notice:not(:empty){display:block;margin:0 0 12px;color:var(--gold)}
#page-traffic #ua-list{scroll-margin-top:16px}
#page-traffic .rank b{text-align:left}
#page-traffic .rank .who{text-align:start}
#page-traffic .legend{gap:5px}
#page-traffic .tableHead{flex-wrap:wrap;gap:8px}
#page-traffic .tools{gap:7px}
#page-traffic .tools>*{margin:0}
#page-traffic #ua-sort{padding:1px 7px;min-height:40px;line-height:normal}
#page-traffic .user .ka-flag,#page-traffic .rank .ka-flag{margin:0 4px}
#page-traffic .rank .who{padding:0 3px}
#page-traffic .rank .n{flex:none}
#page-traffic .rank b{flex:none}
#page-traffic .tile{font-size:14px}
#page-traffic .user b{min-width:0}
#page-traffic .usage{overflow-wrap:anywhere}
#page-traffic .rank .who{display:block}
#page-traffic .legend span{text-align:start}
@media(max-width:730px){
 #page-traffic .tools{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:7px}
 #page-traffic .tools #ua-search{grid-column:1/-1;width:100%}
 #page-traffic .tools #ua-sort{max-width:none;width:100%}
}

#page-traffic #ua-empty[hidden]{display:none}
#dashboard-page .main{min-width:0}
#dashboard-page .main.ua-open>div:first-child{display:none!important}
body[dir=ltr] #page-traffic .rail{direction:ltr}
body[dir=ltr] #page-traffic .rank b{text-align:right}
body[dir=ltr] #page-traffic .dot{margin:0 7px 0 0}
body.light-mode #page-traffic{--ua-card:#fff;--ua-rail:#eae7f3;--line:#d7d6e3;--muted:#625d72;color:#262235;--gold:#a65413;--lav:#7349ac;color-scheme:light}
body.light-mode #page-traffic .tile,body.light-mode #page-traffic .box,body.light-mode #page-traffic .ring .core{background:var(--ua-card)}
body.light-mode #page-traffic .tile span,body.light-mode #page-traffic button,body.light-mode #page-traffic .legend,body.light-mode #page-traffic .thead,body.light-mode #page-traffic footer,body.light-mode #page-traffic .pill,body.light-mode #page-traffic .warn,body.light-mode #page-traffic .ua-expired{color:#403853}
body.light-mode #page-traffic input,body.light-mode #page-traffic select,body.light-mode #page-traffic .edit,body.light-mode #page-traffic .filter .on{color:#28243c;background:#efebf8;border-color:#c6bada}
body.light-mode #page-traffic .line{border-color:var(--line)}
body.light-mode #page-traffic .filter .on{background:#e8defb}
body.light-mode #page-traffic .tile .icon{color:#65449b}
body.light-mode #page-traffic .legend:hover{background:#eee8fb}
body.light-mode #page-traffic .warn{color:#94570d}
body.light-mode #page-traffic .ua-expired{color:#b72c4d}
@media(max-width:960px){#page-traffic .line{grid-template-columns:1.1fr 1.4fr 1fr 1fr .9fr 48px}}
@media(max-width:730px){
 #page-traffic .line{grid-template-columns:minmax(0,1fr) auto auto}
 #page-traffic .thead{display:none}
 #page-traffic .brand span{font-size:14px}
 #page-traffic .brand img{width:35px;margin-right:4px}
 #page-traffic .tools #ua-reset{flex:0 0 auto}
 #page-traffic .tools select{max-width:44%}
 #page-traffic .tools input{font-size:14px}
 #page-traffic #ua-list{scroll-margin-top:80px}
 #page-traffic .tile b{font-size:17px}
 #page-traffic .tiles{gap:8px}
 #page-traffic .tile{padding:9px}
 #page-traffic .tile .stat{gap:3px}
 #page-traffic .tile span{font-size:11px}
 #page-traffic .rank .who{width:80px}
 #page-traffic .rank b{width:70px}
 #page-traffic .graphs .row{flex-wrap:wrap}
 #page-traffic .rank .n{width:17px}
 #page-traffic .rank .ka-flag{width:16px}
}
</style>
</head>
<body>
<div class="bg-fixed"></div>
<div class="grid-fixed"></div>
<div class="panel-stars" id="panel-stars"></div>
<div class="toast" id="toast"></div>

<!-- LOGIN PAGE -->
<div id="login-page" class="login-pending" style="width:100%">
  <div class="login-stars" id="login-stars"></div>
  <div class="login-wrap">
    <svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 144 120" width="144" height="120" class="karasu-mark" aria-hidden="true" focusable="false">
  <defs>
    <linearGradient id="kr-edge" gradientUnits="userSpaceOnUse" x1="38" y1="17" x2="79" y2="102">
      <stop stop-color="#64efbc"/><stop offset=".43" stop-color="#caf8ef"/><stop offset=".75" stop-color="#bc9bff"/><stop offset="1" stop-color="#9952ed"/>
    </linearGradient>
    <linearGradient id="kr-ink" gradientUnits="userSpaceOnUse" x1="42" y1="10" x2="67" y2="104">
      <stop stop-color="#19483f"/><stop offset=".33" stop-color="#101b22"/><stop offset=".59" stop-color="#0b0b13"/><stop offset="1" stop-color="#281641"/>
    </linearGradient>
    <linearGradient id="kr-quill" x1="0" y1="1" x2=".8" y2=".2">
      <stop stop-color="#af74ff"/><stop offset="1" stop-color="#9271ed" stop-opacity="0"/>
    </linearGradient>
  </defs>
  <path fill="url(#kr-ink)" stroke="url(#kr-edge)" stroke-width="2.5" stroke-linejoin="round" d="M7 80C20 63 20 39 33 24C49 5 76 4 94 30C117 35 132 44 138 61Q126 55 105 57L88 60Q79 69 81 85L74 80Q71 98 54 112L57 94L34 105L44 84L17 95L29 71Z"/>
  <path fill="#6beec3" d="M22 58Q36 5 72 17C48 15 37 38 22 58Z"/>
  <path fill="#5fbdad" opacity=".58" d="M30 59Q45 23 67 22Q48 28 30 59Z"/>
  <path fill="url(#kr-quill)" d="M19 90L64 42Q52 72 19 90M37 100L74 53Q65 83 37 100M56 108L76 67Q72 95 56 108"/>
  <path fill="#0a0c12" d="M49 42Q73 26 94 30L86 52L54 54L64 43Z"/>
  <path fill="url(#kr-edge)" d="M92 32Q119 37 134 56Q111 44 84 47Z"/>
  <path fill="#355459" d="M88 44L98 36L104 38L96 39Z"/>
  <path fill="#aca4cc" d="M84 51Q108 48 129 54Q109 52 88 58Z"/>
  <path fill="#68fac1" d="M61 36Q72 36 82 41Q69 51 61 36Z"/>
  <circle cx="72" cy="40" r="3" fill="#091315"/><circle cx="73.4" cy="39.4" r="1.15" fill="white"/>
</svg>
    <div class="login-box">
      <div class="login-logo">
        <div class="login-title" lang="ja">カラス</div>
        <div class="login-sub">Enter your password to continue</div>
      </div>
      <div class="fg">
        <label class="fl" for="login-pw">PASSWORD</label>
        <div class="kr-password">
          <input class="fi" type="password" id="login-pw" autocomplete="off" autocapitalize="off" autocorrect="off" spellcheck="false" readonly data-lpignore="true" data-1p-ignore data-bwignore aria-describedby="kr-caps login-err" placeholder="">
          <button type="button" id="kr-eye" aria-label="نمایش رمز" aria-controls="login-pw" aria-pressed="false">
            <svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
              <path d="M2 12Q6 5 12 5T22 12Q18 19 12 19T2 12Z"/><circle cx="12" cy="12" r="3"/><path class="kr-slash" d="M3 3L21 21"/>
            </svg>
          </button>
        </div>
        <div id="kr-caps" role="status" dir="rtl" hidden>⇪ کلید <bdi>Caps Lock</bdi> روشن است.</div>
      </div>
      <button type="button" id="kr-submit" class="btn btn-gold" aria-busy="false" onclick="doLogin()" style="width:100%;justify-content:center;padding:12px;margin-top:6px">LOGIN</button>
      <div id="login-err" dir="rtl" role="alert" style="color:var(--red);font-size:12px;margin-top:10px;text-align:center;display:none">Invalid password</div>
    </div>
  </div>
</div>

<!-- DASHBOARD -->
<div id="dashboard-page" style="display:none;width:100%">

  <!-- MOBILE HEADER -->
  <div class="mob-hd">
    <div class="mob-tl-group">
      <button class="theme-toggle" onclick="toggleTheme()" id="theme-btn-mob">🌙</button>

    </div>
    <span style="font-family:'Cinzel',serif;font-size:16px;font-weight:700;color:var(--gold);letter-spacing:2px">エムエムディー</span>
  </div>

  <!-- SIDEBAR -->
  <aside class="sidebar" id="sb">

    <nav class="sb-nav">
      <button class="nav-item active" data-page="dashboard">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M12 2l9 5-9 5-9-5z M3 12l9 5 9-5M3 17l9 5 9-5"/></svg>
        <span class="nav-label" data-en="Dashboard" data-fa="داشبورد">Dashboard</span>
      </button>
      <button class="nav-item" data-page="inbounds">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M3 14l4-4h2M15 10h2l4 4v6H3z M12 2v12m-4-4 4 4 4-4"/></svg>
        <span class="nav-label" data-en="Inbounds" data-fa="اینباندها">Inbounds</span>
        <span class="nav-badge" id="nb">0</span>
      </button>
      <button class="nav-item" data-page="traffic">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M2 13h5l4-10 4 17 3-7h4 M17 6h4v4"/></svg>
        <span class="nav-label" data-en="Analytics" data-fa="تحلیل">تحلیل</span>
      </button>
      <button class="nav-item" data-page="addresses">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M12 2l8 4.8v9.5L12 22l-8-5.7V6.8z M8 12l3 3 5-6"/></svg>
        <span class="nav-label" data-en="Clean IP" data-fa="آی‌پی تمیز">Clean IP</span>
      </button>
      <button class="nav-item" data-page="nodes">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M12 9v3l-5 3m5-3 5 3 M12 2l3.5 3.5L12 9 8.5 5.5zM6 14l3.5 3.5L6 21l-3.5-3.5zM18 14l3.5 3.5L18 21l-3.5-3.5z"/></svg>
        <span class="nav-label" data-en="Nodes" data-fa="نودها">نودها</span>
        <span class="nav-badge" id="nodes-badge" style="display:none">0</span>
      </button>
      <button class="nav-item" data-page="security">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M12 2l8 3v9l-8 8-8-8V5z M12 7l2.5 3-2.5 3-2.5-3zM12 13v3"/></svg>
        <span class="nav-label" data-en="Security" data-fa="امنیت">Security</span>
      </button>
      <button class="nav-item" data-page="settings">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M3 7h9m6 0h3M3 17h3m6 0h9 M15 4l3 3-3 3-3-3zM9 14l3 3-3 3-3-3z"/></svg>
        <span class="nav-label" data-en="Settings" data-fa="تنظیمات">Settings</span>
      </button>
      <button class="nav-item logout-mob" onclick="doLogout()">
        <svg class="nav-icon" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M13 3H4v18h9 M9 12h12m-5-5 5 5-5 5"/></svg>
        <span class="nav-label" data-en="Logout" data-fa="خروج">Logout</span>
      </button>
    </nav>
    <div class="sb-bottom">

    </div>
  </aside>
    <!-- Logout button below sidebar -->
    <button class="logout-float" onclick="doLogout()" title="خروج">
      <svg width="14" height="14" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.65" stroke-linecap="square" stroke-linejoin="miter" overflow="visible"><path d="M13 3H4v18h9 M9 12h12m-5-5 5 5-5 5"/></svg>
      <span>خروج</span>
    </button>


  <!-- MAIN CONTENT -->
  <main class="main">                    <div style="text-align:center;padding:0 0 0 0;margin-top:-60px;margin-bottom:-80px;">
      <img src="/client/logo.png" alt="Karasu" onerror="this.onerror=null;this.classList.add('kr-logo-fallback');this.src=document.querySelector('link[rel=icon]').href" style="max-width:470px;width:100%;height:auto;filter:drop-shadow(0 0 20px rgba(59,130,246,0.5));">
    </div>

    <!-- Dashboard -->
    <section class="page active" id="page-dashboard">
      <div class="page-header">
        <div>
          <div class="page-title" data-en="Dashboard" data-fa="داشبورد">Dashboard</div>
        </div>
      </div>

      <div class="alerts-box" id="alerts-box">
        <div class="alerts-title">
          <span>⚠️</span>
          <span data-en="SYSTEM WARNINGS" data-fa="هشدارهای سیستم">SYSTEM WARNINGS</span>
        </div>
        <div id="alerts-list"></div>
      </div>

      <!-- DASHBOARD STATS -->
      <div class="dash-stats">
        <div class="dash-info-card">
          <div class="dash-info-item">
            <div class="di-label" data-en="Inbounds" data-fa="اینباندها">اینباندها</div>
            <div class="di-val" id="sv-links">-</div>
          </div>
          <div class="dash-info-divider"></div>
          <div class="dash-info-item">
            <div class="di-label" data-en="Uptime" data-fa="آپتایم">آپتایم</div>
            <div class="di-val" id="sv-uptime">-</div>
          </div>
          <div class="dash-info-divider"></div>
          <div class="dash-info-item">
            <div class="di-label" data-en="Online · 30s" data-fa="آنلاین · ۳۰ ثانیهٔ اخیر">آنلاین · ۳۰ ثانیهٔ اخیر</div>
            <div class="di-val" id="sv-online">—</div>
          </div>
        </div>
        <div class="dash-circles">
          <div class="circle-stat" role="img" tabindex="0">
            <svg viewBox="0 0 100 100">
              <circle class="cs-bg" cx="50" cy="50" r="42"/>
              <circle class="cs-fill" cx="50" cy="50" r="42" pathLength="100" id="cpu-circle" stroke="#4ade80"/>
            </svg>
            <span class="kr-reading" aria-hidden="true"></span>
            <div class="circle-center">
              <div class="circle-val" id="cpu-v">—</div>
              <div class="circle-label" data-en="CPU" data-fa="CPU">CPU</div>
            </div>
          </div>
          <div class="circle-stat" role="img" tabindex="0">
            <svg viewBox="0 0 100 100">
              <circle class="cs-bg" cx="50" cy="50" r="42"/>
              <circle class="cs-fill" cx="50" cy="50" r="42" pathLength="100" id="mem-circle" stroke="#fbbf24"/>
            </svg>
            <span class="kr-reading" aria-hidden="true"></span>
            <div class="circle-center">
              <div class="circle-val" id="mem-v">—</div>
              <div class="circle-label" data-en="RAM" data-fa="RAM">RAM</div>
            </div>
          </div>
        </div>
      </div>

      <div class="card kr-traffic">
        <div class="kr-chart-head">
          <div class="card-title"><svg width="22" height="22" viewBox="0 0 24 24" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="1.8" fill="none" aria-hidden="true"><path d="M2 13h5l3-9 4 16 3-10 2 3h3"/></svg><span data-en="Network traffic" data-fa="ترافیک شبکه">ترافیک شبکه</span></div>
          <div role="group" aria-label="Traffic range" class="kr-tabs">
            <button data-hours="1" aria-pressed="false" data-en="1 hour" data-fa="۱ ساعت">۱ ساعت</button>
            <button data-hours="6" aria-pressed="false" data-en="6 hours" data-fa="۶ ساعت">۶ ساعت</button>
            <button data-hours="24" aria-pressed="true" data-en="24 hours" data-fa="۲۴ ساعت">۲۴ ساعت</button>
            <button data-hours="168" aria-pressed="false" data-en="7 days" data-fa="۷ روز">۷ روز</button>
          </div>
        </div>
        <div class="kr-meta">
          <div class="kr-total" title="Asia/Tehran"><span data-en="Today" data-fa="مصرف امروز">مصرف امروز</span><b id="kr-today">–</b></div>
          <div class="kr-total"><span data-fa="کل ترافیک" data-en="Total traffic">کل ترافیک</span><b id="t-tr">–</b></div>
          <div class="kr-total"><span data-fa="کل درخواست‌ها" data-en="Total requests">کل درخواست‌ها</span><b id="t-rq">–</b></div>
          <div class="kr-legend"><span class="kr-down" data-en="Download" data-fa="دانلود">دانلود</span><span class="kr-up" data-en="Upload" data-fa="آپلود">آپلود</span></div>
        </div>
        <div class="chart-container"><canvas id="tc" role="img" aria-label="Download / Upload"></canvas><div id="kr-empty" role="status"><span>…</span></div></div>
      </div>
    </section>

    <!-- Inbounds -->
    <section class="page" id="page-inbounds">
      <div class="page-header">
        <div>
          <div class="page-title"><span data-en="Inbounds" data-fa="اینباندها">Inbounds</span><span id="ki-count">0</span></div>
        </div>
        <div class="ki-top-actions">
          <button type="button" id="ki-refresh" class="btn" onclick="kiRefresh(true)" aria-controls="ki-sync-status" aria-busy="false">
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linejoin="miter" aria-hidden="true"><path d="M21 4v6h-6M3 20v-6h6M21 10l-6-6H8L3 9m0 5 6 6h7l5-5"/></svg>
            <span data-fa="به‌روزرسانی" data-en="Refresh">Refresh</span>
          </button>
          <button class="btn btn-gold" onclick="showAddMo()" data-en="+ Add" data-fa="+ افزودن">+ Add</button>
        </div>
      </div>
      <div id="ki-sync-status" role="status" aria-live="polite" aria-atomic="true"></div>
      <div class="tb">
        <div class="search-wrap">
          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg>
          <input id="srch" data-ph-en="Search name…" data-ph-fa="جستجوی نام…" placeholder="Search name…" oninput="filterLinks()">
        </div>
        <div class="filter-chips">
          <button class="chip active" data-filter="all" onclick="setFilter('all',this)" data-en="All" data-fa="همه">All</button>
          <button class="chip" data-filter="active" onclick="setFilter('active',this)" data-en="Active" data-fa="فعال">Active</button>
          <button class="chip" data-filter="off" onclick="setFilter('off',this)" data-en="Off" data-fa="غیرفعال">Off</button>
        </div>
      </div>
      <div class="kr-list-shell">
        <div class="d-cards" id="dcards"></div>
        <div class="empty" id="lempty" style="display:none" data-en="No inbounds found" data-fa="هیچ اینباندی یافت نشد">No inbounds found</div>
      </div>
    </section>

    <!-- Traffic -->
    <section class="page" id="page-traffic">
  <header>
    <div><h1 data-fa="تحلیل کاربران" data-en="User analytics">تحلیل کاربران</h1></div>
    <div class="brand"><img id="ua-logo" alt="" width="48"><span lang="ja">カラス</span></div>
  </header>
  <small id="ua-notice" role="status"></small>
  <div id="ua-tiles" class="grid tiles"></div>
  <div class="grid graphs">
    <div class="box"><div class="row"><h2 data-fa="پرمصرف‌ترین کاربران" data-en="Top users">پرمصرف‌ترین کاربران</h2><small data-fa="مصرف ثبت‌شده" data-en="Recorded usage">مصرف ثبت‌شده</small></div><div id="ua-bars"></div></div>
    <div class="box"><div class="row"><h2 data-fa="وضعیت سهمیه‌ها" data-en="Quota status">وضعیت سهمیه‌ها</h2><small data-fa="تعداد کاربران" data-en="Users">تعداد کاربران</small></div>
    <div class="ring" id="ua-ring"><div class="core"><strong id="ua-total"></strong><small data-fa="کل کاربران" data-en="Total users">کل کاربران</small></div></div><div id="ua-legend"></div></div>
  </div>
  <div class="box" id="ua-list">
    <div class="row tableHead"><h2 id="ua-title"></h2><div class="tools">
      <input id="ua-search" type="search" data-ph-fa="جست‌وجوی نام کاربر" data-ph-en="Search users" aria-label="جست‌وجوی نام کاربر / Search users">
      <select id="ua-sort" aria-label="مرتب‌سازی / Sort">
        <option value="use" data-fa="بیشترین مصرف" data-en="Most usage">بیشترین مصرف</option>
        <option value="left" data-fa="کمترین حجم باقی‌مانده" data-en="Least data left">کمترین حجم باقی‌مانده</option>
        <option value="days" data-fa="نزدیک‌ترین انقضا" data-en="Earliest expiry">نزدیک‌ترین انقضا</option>
        <option value="ratio" data-fa="بیشترین درصد مصرف" data-en="Highest usage %">بیشترین درصد مصرف</option>
      </select>
      <button class="reset" id="ua-reset" data-fa="پاک کردن فیلتر" data-en="Clear filters">پاک کردن فیلتر</button>
    </div></div>
    <div id="ua-filters" class="filter"></div>
    <div class="line thead"><span data-fa="نام کاربر" data-en="User">نام کاربر</span><span data-fa="مصرف از سهمیه" data-en="Usage / quota">مصرف از سهمیه</span><span data-fa="باقی‌مانده" data-en="Remaining">باقی‌مانده</span><span data-fa="اعتبار" data-en="Validity">اعتبار</span><span data-fa="وضعیت حجم" data-en="Usage %">وضعیت حجم</span><span data-fa="ویرایش" data-en="Edit">ویرایش</span></div>
    <div id="ua-rows"></div><div id="ua-empty" class="ua-empty" hidden></div>
  </div>
  <footer data-fa="نقطهٔ سبز یعنی آنلاین در ۳۰ ثانیهٔ اخیر. مصرف هر کاربر از آخرین بازنشانی حجم محاسبه می‌شود." data-en="Green means online in the last 30 seconds. Usage is measured since each user’s last reset."></footer>
</section>

    <!-- Nodes -->
    <section class="page" id="page-nodes">
      <div class="page-header">
        <div>
          <div class="page-title" data-en="Nodes" data-fa="نودها">نودها</div>
          <div class="page-sub" data-en="Manage up to 5 nodes (Master + Slaves)" data-fa="مدیریت حداکثر ۵ نود (مستر + نودها)">مدیریت حداکثر ۵ نود</div>
        </div>
        <div style="display:flex;gap:6px;flex-wrap:wrap">
          <button class="btn btn-ghost" onclick="testAllNodes()" data-en="🔍 Test All" data-fa="🔍 تست همه">🔍 تست همه</button>
        </div>
      </div>

      <div id="nodes-list" style="display:flex;flex-direction:column;gap:12px"></div>
    </section>

    <!-- Clean IP -->
    <section class="page" id="page-addresses">
      <div class="page-header">
        <div><div class="page-title" data-en="Clean IP" data-fa="آی‌پی تمیز">Clean IP</div><div class="page-sub" data-en="Subscription alternative addresses" data-fa="آدرس‌های جایگزین اشتراک">Subscription alternative addresses</div></div>
        <div style="display:flex;gap:6px;flex-wrap:wrap">
          <button class="btn btn-ghost" onclick="importAddrs('railway')" data-en="🚄 Railway IP" data-fa="🚄 آی‌پی ریلوی">🚄 Railway IP</button>
          <button class="btn btn-danger" onclick="delAllAddrs()" data-en="Delete All" data-fa="پاک کردن همه">Delete All</button>
          <button class="btn btn-gold" onclick="showAddAddrMo()" data-en="+ Add" data-fa="+ افزودن">+ Add</button>
        </div>
      </div>
      <div class="card">
        <div style="font-size:12px;color:var(--text3);margin-bottom:12px" data-en="Add your own clean IPs or import from Railway/Cloudflare" data-fa="آی‌پی‌های تمیز خودت رو اضافه کن یا از Railway/Cloudflare ایمپورت کن">Add your own clean IPs or import from Railway/Cloudflare</div>
        <div id="addr-list"></div>
      </div>
    </section>

    <!-- Security & Settings -->
    <section class="page" id="page-security">
      <div class="page-header"><div><div class="page-title" data-en="Security & Settings" data-fa="امنیت و تنظیمات">Security & Settings</div><div class="page-sub" data-en="Settings, Password & Live logs" data-fa="تنظیمات، تغییر رمز پنل و لاگ‌های زنده">Settings, Password & Live logs</div></div></div>
      <div class="grid-2">
                <div class="card">
          <div class="card-hd"><div class="card-title" data-en="Telegram Bot Settings" data-fa="تنظیمات ربات تلگرام">Telegram Bot Settings</div></div>
          <div class="fg"><label class="fl" data-en="Bot Token" data-fa="توکن ربات">Bot Token</label><input class="fi" type="text" id="tg-token" placeholder="123456:ABC-DEF..."></div>
          <div class="fg"><label class="fl" data-en="Admin Chat ID" data-fa="شناسه ادمین">Admin Chat ID</label><input class="fi" type="text" id="tg-admin-id" placeholder="987654321"></div>
          <button class="btn btn-gold" onclick="saveSettings()" style="margin-top:10px;width:100%;justify-content:center" data-en="Save & Restart Bot" data-fa="ذخیره و ریستارت ربات">Save & Restart Bot</button>
        </div>
        <div class="card">
          <div class="card-hd"><div class="card-title" data-en="Change Password" data-fa="تغییر رمز عبور">Change Password</div></div>
          <div class="fg"><label class="fl" data-en="Current Password" data-fa="رمز فعلی">Current Password</label><input class="fi" type="password" id="cpw" placeholder="Current password"></div>
          <div class="fg"><label class="fl" data-en="New Password" data-fa="رمز جدید">New Password</label><input class="fi" type="password" id="npw" placeholder="Min 4 chars"></div>
          <button class="btn btn-gold" onclick="chgPw()" style="margin-top:10px;width:100%;justify-content:center" data-en="Update Password" data-fa="بروزرسانی رمز">Update Password</button>
        </div>
      </div>
      <div class="card" style="margin-top:14px">
        <div class="card-hd"><div class="card-title" data-en="Live Logs" data-fa="لاگ‌های زنده">Live Logs</div></div>
        <div class="live-logs-container" id="log-container">Connecting to live logs...</div>
      </div>
    </section>

    <!-- Settings -->
    <section class="page" id="page-settings">
      <div class="page-header"><div><div class="page-title" data-en="Settings" data-fa="تنظیمات">Settings</div><div class="page-sub" data-en="Railway Permanent Database & Preferences" data-fa="دیتابیس دائمی Railway و تنظیمات">Railway Permanent Database & Preferences</div></div></div>

        <!-- Panel Role & Node Settings -->
      <div class="card" style="border:1px solid rgba(96,165,250,0.3);margin-bottom:14px">
        <div class="card-hd">
          <div class="card-title" style="color:var(--gold)">🌐 <span data-en="Panel Role & Node Settings" data-fa="نقش پنل و تنظیمات نود">نقش پنل و تنظیمات نود</span></div>
          <span id="prole-status" style="font-size:11px;color:var(--text3)">-</span>
        </div>
        <div style="font-size:11px;color:var(--text3);margin-bottom:12px;line-height:1.6" data-en="Choose whether this panel acts as a Master (central) or as a Node (Slave). If Node, copy the API token and enter it in the Master panel." data-fa="انتخاب کنید که این پنل به عنوان Master (مرکزی) یا Node (نود) عمل کند. اگر نود، توکن API را کپی کرده و در پنل Master وارد کنید.">
          انتخاب کنید که این پنل به عنوان Master (مرکزی) یا Node (نود) عمل کند. اگر نود، توکن API را کپی کرده و در پنل Master وارد کنید.
        </div>

        <!-- Role Selector -->
        <div class="fg">
          <label class="fl" data-en="Panel Role" data-fa="نقش پنل">نقش پنل</label>
          <div style="display:flex;gap:10px;margin-top:6px">
            <label style="display:flex;align-items:center;gap:8px;padding:10px 14px;border:1px solid var(--border);border-radius:10px;cursor:pointer;flex:1;transition:all .2s" id="prole-master-label">
              <input type="radio" name="panel_role" value="master" id="prole-master" style="accent-color:var(--gold)">
              <span style="font-weight:700">🔑 Master</span>
              <span style="font-size:10px;color:var(--text3)" data-en="(Central)" data-fa="(مرکزی)">(مرکزی)</span>
            </label>
            <label style="display:flex;align-items:center;gap:8px;padding:10px 14px;border:1px solid var(--border);border-radius:10px;cursor:pointer;flex:1;transition:all .2s" id="prole-slave-label">
              <input type="radio" name="panel_role" value="slave" id="prole-slave" style="accent-color:var(--gold)">
              <span style="font-weight:700">🖥️ Node</span>
              <span style="font-size:10px;color:var(--text3)" data-en="(Slave)" data-fa="(نود)">(نود)</span>
            </label>
          </div>
        </div>

        <!-- Panel Name -->
        <div class="fg">
          <label class="fl" data-en="Panel Name" data-fa="نام پنل">نام پنل</label>
          <input class="fi" type="text" id="prole-name" placeholder="e.g. Netherlands-1">
        </div>

        <!-- Panel Country -->
        <div class="fg">
          <label class="fl" data-en="Country / Flag" data-fa="کشور / پرچم">کشور / پرچم</label>
          <select class="fs" id="prole-country">
            <option value="">Loading countries...</option>
          </select>
        </div>

        <!-- API Token -->
        <div class="fg" id="prole-token-section">
                <!-- Master Settings (فقط وقتی Node انتخاب شده) -->
        <div class="fg" id="prole-master-section" style="display:none">
          <div style="border:1px solid var(--border);border-radius:10px;padding:12px;margin-top:8px">
            <div style="font-weight:700;margin-bottom:10px;color:var(--gold)">🔗 اتصال به پنل Master</div>
            
            <div class="fg">
              <label class="fl">Slot این پنل</label>
              <select class="fs" id="prole-slot">
                <option value="1">1 - 🇺🇸 America</option>
                <option value="2">2 - 🇸🇬 Singapore</option>
                <option value="3">3 - 🇳🇱 Netherlands</option>
                <option value="4">4 - 🇫🇮 Finland</option>
                <option value="5">5 - 🇩🇪 Germany</option>
                <option value="6">6 - 🇵🇱 Poland</option>
                <option value="7">7 - 🇨🇦 Canada</option>
                <option value="8">8 - 🇯🇵 Japan</option>
                <option value="9">9 - 🇫🇷 France</option>
                <option value="10">10 - 🇯🇵 Japan</option>
                <option value="11">11 - 🇪🇸 Spain</option>
                <option value="12">12 - 🇸🇪 Sweden</option>
                <option value="13">13 - 🇨🇭 Switzerland</option>
                <option value="14">14 - 🇬🇧 United Kingdom</option>
                <option value="15">15 - 🇦🇪 UAE</option>
                <option value="16">16 - 🇰🇷 South Korea</option>
                <option value="17">17 - 🇧🇷 Brazil</option>
              </select>
              <div style="font-size:10px;color:var(--text3);margin-top:4px">توی پنل Master، توی کدوم اسلات قرار داری؟</div>
            </div>
            
            <div class="fg">
              <label class="fl">آدرس پنل Master</label>
              <input class="fi" type="text" id="prole-master-url" placeholder="https://hl-panel.up.railway.app" style="font-family:monospace;font-size:12px">
            </div>
            
            <div class="fg">
              <label class="fl">توکن Master</label>
              <input class="fi" type="text" id="prole-master-token" placeholder="nd_xxxxxxxxxxxxxxxxx" style="font-family:monospace;font-size:12px">
              <div style="font-size:10px;color:var(--text3);margin-top:4px">از پنل Master → تنظیمات → نقش پنل → کپی توکن</div>
            </div>
          </div>
        </div>
          <label class="fl" data-en="API Token (for Master to connect)" data-fa="توکن API (برای اتصال مستر)">توکن API (برای اتصال مستر)</label>
          <div style="display:flex;gap:8px;align-items:stretch">
            <input class="fi" type="text" id="prole-token" readonly style="flex:1;font-family:monospace;font-size:11px;background:var(--surface3)">
            <button class="btn btn-ghost btn-sm" onclick="copyPanelToken()" id="prole-copy-btn" style="white-space:nowrap">📋 <span data-en="Copy" data-fa="کپی">کپی</span></button>
            <button class="btn btn-danger btn-sm" onclick="regeneratePanelToken()" id="prole-regen-btn" style="white-space:nowrap">🔄 <span data-en="Regen" data-fa="جدید">جدید</span></button>
          </div>
          <div style="font-size:10px;color:var(--red);margin-top:6px;line-height:1.5" data-en="⚠️ Keep this token secret. Only share it with your Master panel." data-fa="⚠️ این توکن رو مخفی نگه دار. فقط با پنل Master به اشتراک بذار.">
            ⚠️ این توکن رو مخفی نگه دار. فقط با پنل Master به اشتراک بذار.
          </div>
        </div>

        <!-- Save Button -->
        <button class="btn btn-gold" onclick="savePanelRole()" style="width:100%;justify-content:center;margin-top:8px" id="prole-save-btn">
          💾 <span data-en="Save Panel Settings" data-fa="ذخیره تنظیمات پنل">ذخیره تنظیمات پنل</span>
        </button>
      </div>
   
      <!-- Permanent Database -->
      <div class="card" style="border:1px solid rgba(129,140,248,0.25)">
        <div class="card-hd">
          <div class="card-title" style="color:#818cf8">💾 <span data-en="Permanent Database" data-fa="دیتابیس دائمی">Permanent Database</span></div>
          <span id="rdb-status" style="font-size:11px;color:var(--text3)">-</span>
        </div>
        <div style="font-size:11px;color:var(--text3);margin-bottom:12px;line-height:1.5" data-en="Connect to Railway, select a project and ensure a persistent volume at /data exists for permanent storage." data-fa="به Railway متصل شوید، یک پروژه انتخاب کنید و مطمئن شوید یک volume پایدار در مسیر /data وجود دارد.">
          Connect to Railway, select a project and ensure a persistent volume at /data exists for permanent storage.
        </div>
        <div class="fg">
          <label class="fl" data-en="Railway Token" data-fa="توکن Railway">Railway Token</label>
          <div style="display:flex;gap:8px">
            <input class="fi" type="password" id="rw-token" placeholder="rly_..." style="flex:1">
            <button class="btn btn-ghost btn-sm" onclick="fetchRailwayProjects()" id="rw-fetch-btn" data-en="Fetch" data-fa="دریافت">Fetch</button>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="Project" data-fa="پروژه">Project</label>
          <select class="fs" id="rw-project" disabled>
            <option value="" data-en="-- Select a project --" data-fa="-- پروژه را انتخاب کنید --">-- Select a project --</option>
          </select>
        </div>
        <div class="fg" id="rw-volume-info" style="display:none">
          <div style="display:flex;align-items:center;gap:10px;padding:12px;border-radius:8px;border:1px solid var(--border)" id="rw-volume-box">
            <span id="rw-volume-icon" style="font-size:20px">❓</span>
            <div>
              <div id="rw-volume-title" style="font-weight:600;font-size:13px">-</div>
              <div id="rw-volume-desc" style="font-size:11px;color:var(--text3);margin-top:2px">-</div>
            </div>
            <button class="btn btn-gold btn-sm" id="rw-create-btn" style="margin-left:auto;display:none" onclick="createRailwayVolume()" data-en="Create Volume" data-fa="ایجاد Volume">Create Volume</button>
          </div>
        </div>
      </div>

      
    </section>

  </main>
</div>

<!-- Modals -->
<div class="mo" id="mo-add" onclick="if(event.target===this)this.classList.remove('show')">
<div class="ka-shell" role="dialog" aria-modal="true" aria-labelledby="ka-title"><header><div><b id="ka-title"><span data-fa="ایجاد کلاینت" data-en="Create client">ایجاد کلاینت</span></b></div><button type="button" id="close" aria-label="بستن">×</button></header>
<main class="ip-field"><section><nav><button type="button" id="basic" aria-pressed="true"><span data-fa="مشخصات و پلن" data-en="Details & plan">مشخصات و پلن</span></button><button type="button" id="tech" aria-pressed="false"><span data-fa="تنظیمات پیشرفته" data-en="Advanced">تنظیمات پیشرفته</span></button></nav>
<div id="general"><div class="row"><label for="nl"><span data-fa="نام کلاینت" data-en="Client name">نام کلاینت</span></label><small><span data-fa="پرچم به نام اضافه می‌شود" data-en="Flag prefixes the name">پرچم به نام اضافه می‌شود</span></small></div><div class="ka-input"><button id="ka-prefix" type="button" hidden>×</button><input id="nl" data-ph-en="e.g. User 1" data-ph-fa="مثلاً کاربر ۱" dir="auto"></div><div id="flags">
<button type="button" data-flag="🇳🇱" title="Netherlands" data-title-fa="هلند" data-title-en="Netherlands" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="#ae1c28"/><rect width="30" height="6.67" y="6.67" fill="white"/><rect width="30" height="6.67" y="13.33" fill="#21468b"/></svg></button>
<button type="button" data-flag="🇺🇸" title="USA" data-title-fa="آمریکا" data-title-en="USA" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="white"/><rect width="30" height="1.54" y="0.0" fill="#b22234"/><rect width="30" height="1.54" y="3.077" fill="#b22234"/><rect width="30" height="1.54" y="6.154" fill="#b22234"/><rect width="30" height="1.54" y="9.231" fill="#b22234"/><rect width="30" height="1.54" y="12.308" fill="#b22234"/><rect width="30" height="1.54" y="15.385" fill="#b22234"/><rect width="30" height="1.54" y="18.462" fill="#b22234"/><rect width="13" height="10.77" fill="#3c3b6e"/><g fill="white"><circle cx="1.10" cy="1.05" r=".42"/><circle cx="3.26" cy="1.05" r=".42"/><circle cx="5.42" cy="1.05" r=".42"/><circle cx="7.58" cy="1.05" r=".42"/><circle cx="9.74" cy="1.05" r=".42"/><circle cx="11.90" cy="1.05" r=".42"/><circle cx="2.18" cy="2.13" r=".42"/><circle cx="4.34" cy="2.13" r=".42"/><circle cx="6.50" cy="2.13" r=".42"/><circle cx="8.66" cy="2.13" r=".42"/><circle cx="10.82" cy="2.13" r=".42"/><circle cx="1.10" cy="3.21" r=".42"/><circle cx="3.26" cy="3.21" r=".42"/><circle cx="5.42" cy="3.21" r=".42"/><circle cx="7.58" cy="3.21" r=".42"/><circle cx="9.74" cy="3.21" r=".42"/><circle cx="11.90" cy="3.21" r=".42"/><circle cx="2.18" cy="4.29" r=".42"/><circle cx="4.34" cy="4.29" r=".42"/><circle cx="6.50" cy="4.29" r=".42"/><circle cx="8.66" cy="4.29" r=".42"/><circle cx="10.82" cy="4.29" r=".42"/><circle cx="1.10" cy="5.37" r=".42"/><circle cx="3.26" cy="5.37" r=".42"/><circle cx="5.42" cy="5.37" r=".42"/><circle cx="7.58" cy="5.37" r=".42"/><circle cx="9.74" cy="5.37" r=".42"/><circle cx="11.90" cy="5.37" r=".42"/><circle cx="2.18" cy="6.45" r=".42"/><circle cx="4.34" cy="6.45" r=".42"/><circle cx="6.50" cy="6.45" r=".42"/><circle cx="8.66" cy="6.45" r=".42"/><circle cx="10.82" cy="6.45" r=".42"/><circle cx="1.10" cy="7.53" r=".42"/><circle cx="3.26" cy="7.53" r=".42"/><circle cx="5.42" cy="7.53" r=".42"/><circle cx="7.58" cy="7.53" r=".42"/><circle cx="9.74" cy="7.53" r=".42"/><circle cx="11.90" cy="7.53" r=".42"/><circle cx="2.18" cy="8.61" r=".42"/><circle cx="4.34" cy="8.61" r=".42"/><circle cx="6.50" cy="8.61" r=".42"/><circle cx="8.66" cy="8.61" r=".42"/><circle cx="10.82" cy="8.61" r=".42"/><circle cx="1.10" cy="9.69" r=".42"/><circle cx="3.26" cy="9.69" r=".42"/><circle cx="5.42" cy="9.69" r=".42"/><circle cx="7.58" cy="9.69" r=".42"/><circle cx="9.74" cy="9.69" r=".42"/><circle cx="11.90" cy="9.69" r=".42"/></g></svg></button>
<button type="button" data-flag="🇸🇬" title="Singapore" data-title-fa="سنگاپور" data-title-en="Singapore" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="white"/><rect width="30" height="10" y="0" fill="#ef3340"/><circle cx="5.6" cy="5" r="3.8" fill="white"/><circle cx="7.3" cy="5" r="3.8" fill="#ef3340"/><polygon fill="white" points="8.00,1.69 8.21,2.31 8.87,2.32 8.34,2.71 8.53,3.34 8.00,2.95 7.47,3.34 7.66,2.71 7.13,2.32 7.79,2.31"/><polygon fill="white" points="5.80,3.44 6.01,4.06 6.67,4.07 6.14,4.46 6.33,5.09 5.80,4.70 5.27,5.09 5.46,4.46 4.93,4.07 5.59,4.06"/><polygon fill="white" points="10.20,3.44 10.41,4.06 11.07,4.07 10.54,4.46 10.73,5.09 10.20,4.70 9.67,5.09 9.86,4.46 9.33,4.07 9.99,4.06"/><polygon fill="white" points="6.65,6.09 6.86,6.71 7.52,6.72 6.99,7.11 7.18,7.74 6.65,7.35 6.12,7.74 6.31,7.11 5.78,6.72 6.44,6.71"/><polygon fill="white" points="9.35,6.09 9.56,6.71 10.22,6.72 9.69,7.11 9.88,7.74 9.35,7.35 8.82,7.74 9.01,7.11 8.48,6.72 9.14,6.71"/></svg></button>
<button type="button" data-flag="🇩🇪" title="Germany" data-title-fa="آلمان" data-title-en="Germany" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="#000"/><rect width="30" height="6.67" y="6.67" fill="#d00"/><rect width="30" height="6.67" y="13.33" fill="#ffce00"/></svg></button>
<button type="button" data-flag="🇮🇳" title="India" data-title-fa="هند" data-title-en="India" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="white"/><rect width="30" height="6.67" y="0" fill="#ff9933"/><rect width="30" height="6.67" y="13.33" fill="#138808"/><g fill="none" stroke="#000080" stroke-width=".37"><circle cx="15" cy="10" r="2.75"/><path d="M15 7.25V12.75" transform="rotate(0 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(15 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(30 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(45 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(60 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(75 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(90 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(105 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(120 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(135 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(150 15 10)" stroke-width=".12"/><path d="M15 7.25V12.75" transform="rotate(165 15 10)" stroke-width=".12"/></g></svg></button>
<button type="button" data-flag="🇨🇦" title="Canada" data-title-fa="کانادا" data-title-en="Canada" aria-pressed="false"><svg class="ka-flag" viewBox="0 0 30 20" aria-hidden="true"><rect width="30" height="20" y="0" fill="white"/><path fill="#e11" d="M0 0h7v20H0zm23 0h7v20h-7zM15 2l1.5 3 1.6-.8-.9 5 2.2-2.3.4 1.4 2.2-.5-.9 2.6 1 .5-4 3.1.5 1.6-3.3-.6.1 3h-.8l.1-3-3.3.6.5-1.6-4-3.1 1-.5L8 7.8l2.2.5.4-1.4 2.2 2.3-.9-5 1.6.8Z"/></svg></button>
</div>
<div class="row"><b><span data-fa="انتخاب پلن" data-en="Plan">انتخاب پلن</span></b><small><span data-fa="مقادیر قابل ویرایش‌اند" data-en="Editable limits">مقادیر قابل ویرایش‌اند</span></small></div>
<div class="grid"><button class="ka-plan" type="button" data-plan="10,7,1"><span data-fa="هفتگی" data-en="Weekly">هفتگی</span><small><span data-fa="۱۰ گیگ · ۷ روز" data-en="10 GB · 7 days">۱۰ گیگ · ۷ روز</span></small></button><button class="ka-plan" type="button" data-plan="50,30,2"><span data-fa="ماهانه" data-en="Monthly">ماهانه</span><small><span data-fa="۵۰ گیگ · ۳۰ روز" data-en="50 GB · 30 days">۵۰ گیگ · ۳۰ روز</span></small></button><button class="ka-plan" type="button" data-plan="0,0,0"><span data-fa="نامحدود" data-en="Unlimited">نامحدود</span><small><span data-fa="بدون سقف" data-en="No limits">بدون سقف</span></small></button></div>
<div class="grid"><label><span data-fa="حجم ترافیک" data-en="Traffic">حجم ترافیک</span><span class="box"><input type="number" min="0" step="any" placeholder="∞" id="nv"><select id="nu" dir="ltr" aria-label="واحد"><option>GB</option><option>MB</option></select></span></label><label><span data-fa="مدت اعتبار" data-en="Validity">مدت اعتبار</span><span class="box"><input type="number" min="0" placeholder="∞" id="nd"><small><span data-fa="روز" data-en="Days">روز</span></small></span></label><label><span data-fa="آی‌پی هم‌زمان" data-en="IP limit">آی‌پی هم‌زمان</span><span class="box"><input type="number" min="0" step="1" max="2147483647" placeholder="∞" id="nc"><small>IP</small></span></label></div>
<small class="ka-hint"><span data-fa="صفر یا خالی یعنی نامحدود" data-en="Zero or blank means unlimited">صفر یا خالی یعنی نامحدود</span></small><div class="row"><span data-fa="پروتکل‌ها" data-en="Protocols">پروتکل‌ها</span><small><span data-fa="انتخاب هم‌زمان ممکن است" data-en="Select one or both">انتخاب هم‌زمان ممکن است</span></small></div><div class="checks"><input type="checkbox" checked id="n_vless_enabled"><label for="n_vless_enabled">VLESS</label><input type="checkbox" id="n_trojan_enabled"><label for="n_trojan_enabled">Trojan</label></div></div>
<div id="more" hidden>
      <div class="ka-variant" id="n_vless_box"><b>VLESS</b>
        <div class="fr">
          <div class="fg">
            <label class="fl" data-en="Transport" data-fa="ترابرد">Transport</label>
            <select class="fs" id="n_vless_transport" onchange="syncAlpnDefault('vless','n_vless_transport','n_vless_alpn')">
              <option value="ws">WebSocket</option>
              <option value="xhttp-packet-up">XHTTP (packet-up)</option>
              <option value="xhttp-stream-up">XHTTP (stream-up)</option>
            </select>
          </div>
          <div class="fg">
            <label class="fl" data-en="Fingerprint" data-fa="فینگرپرینت">Fingerprint</label>
            <select class="fs" id="n_vless_fp">
              <option value="chrome">chrome</option><option value="firefox">firefox</option><option value="safari">safari</option>
              <option value="ios">ios</option><option value="android">android</option><option value="edge">edge</option>
              <option value="360">360</option><option value="qq">qq</option><option value="random">random</option><option value="randomized">randomized</option>
            </select>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="ALPN" data-fa="ALPN">ALPN</label>
          <select class="fs" id="n_vless_alpn">
            <option value="h3">h3</option><option value="h2">h2</option><option value="http/1.1">http/1.1</option>
            <option value="h3,h2,http/1.1">h3,h2,http/1.1</option><option value="h3,h2">h3,h2</option><option value="h2,http/1.1">h2,http/1.1</option>
          </select>
        </div>
      </div>
      <div class="ka-variant" id="n_trojan_box" style="display:none"><b>Trojan</b>
        <div class="fr">
          <div class="fg">
            <label class="fl" data-en="Transport" data-fa="ترابرد">Transport</label>
            <select class="fs" id="n_trojan_transport" onchange="syncAlpnDefault('trojan','n_trojan_transport','n_trojan_alpn')">
              <option value="ws">WebSocket</option>
              <option value="xhttp-packet-up">XHTTP (packet-up)</option>
              <option value="xhttp-stream-up">XHTTP (stream-up)</option>
            </select>
          </div>
          <div class="fg">
            <label class="fl" data-en="Fingerprint" data-fa="فینگرپرینت">Fingerprint</label>
            <select class="fs" id="n_trojan_fp">
              <option value="chrome">chrome</option><option value="firefox">firefox</option><option value="safari">safari</option>
              <option value="ios">ios</option><option value="android">android</option><option value="edge">edge</option>
              <option value="360">360</option><option value="qq">qq</option><option value="random">random</option><option value="randomized">randomized</option>
            </select>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="ALPN" data-fa="ALPN">ALPN</label>
          <select class="fs" id="n_trojan_alpn">
            <option value="h3">h3</option><option value="h2">h2</option><option value="http/1.1">http/1.1</option>
            <option value="h3,h2,http/1.1">h3,h2,http/1.1</option><option value="h3,h2">h3,h2</option><option value="h2,http/1.1">h2,http/1.1</option>
          </select>
        </div>
      </div>
<label><span data-fa="پورت" data-en="Port">پورت</span><input id="port" value="443" readonly></label>
<div class="ka-extra">
        <input type="checkbox" id="n_external_enabled" style="width:16px;height:16px;accent-color:var(--gold)" onchange="toggleExternalBox('n')">
        <label for="n_external_enabled" style="font-weight:700;cursor:pointer" data-en="Add External Config" data-fa="کانفیگ خارجی اضافه کن">کانفیگ خارجی اضافه کن</label>
      </div>
      <div id="n_external_box" style="display:none">
        <label class="fl" data-en="External Config (vless:// or trojan://)" data-fa="کانفیگ خارجی (vless:// یا trojan://)">کانفیگ خارجی</label>
        <textarea class="fi" id="n_external_config" rows="8" placeholder="vless://... (هر خط یکی)" style="resize:vertical;font-family:monospace;font-size:11px;width:100%;min-height:160px"></textarea>
      </div>
<label for="nc" data-fa="انتخاب سریع سقف آی‌پی" data-en="Quick IP limit">انتخاب سریع سقف آی‌پی</label>
      <div class="ip-picks" dir="ltr"><button type="button" data-cap="1" aria-pressed="false">1</button><button type="button" data-cap="2" aria-pressed="false">2</button><button type="button" data-cap="3" aria-pressed="false">3</button><button type="button" data-cap="4" aria-pressed="false">4</button><button type="button" data-cap="5" aria-pressed="false">5</button><button type="button" data-cap="0" aria-pressed="false">∞</button></div>
</div></section>
<aside><div class="inner"><div class="art"><span class="brand" lang="ja">カラス</span><span class="live"><span data-fa="پیش‌نمایش زنده" data-en="Live preview">پیش‌نمایش زنده</span></span>
<svg viewBox="0 0 300 176" aria-hidden="true">
<defs>
<linearGradient id="wave"><stop stop-color="#9d67ff"/><stop offset=".25" stop-color="#c6a4ff"/><stop offset=".5" stop-color="#6a3aba" stop-opacity=".04"/><stop offset=".78" stop-color="#9d70fe"/><stop offset="1" stop-color="#c49aff"/></linearGradient>
<linearGradient id="feather" x2=".8" y2="1"><stop stop-color="#faf0ff"/><stop offset=".42" stop-color="#cca8ff"/><stop offset="1" stop-color="#693ae0"/></linearGradient>
<pattern id="dots" width="11" height="11" patternUnits="userSpaceOnUse"><circle cx="1" cy="1" r=".65" fill="#d7acf9" opacity=".2"/></pattern></defs>
<rect y="35" width="300" height="122" fill="url(#dots)"/>
<g fill="none" stroke="url(#wave)" stroke-width=".65"><path opacity="0.19" d="M-5 56 C50 142.0 72 154 146 102 S245 22 305 92"/><path opacity="0.21" d="M-5 59 C50 143.3 72 150 146 102 S245 28 305 94"/><path opacity="0.24" d="M-5 62 C50 144.6 72 146 146 102 S245 34 305 96"/><path opacity="0.26" d="M-5 65 C50 145.9 72 142 146 102 S245 40 305 98"/><path opacity="0.29" d="M-5 68 C50 147.2 72 138 146 102 S245 46 305 100"/><path opacity="0.31" d="M-5 71 C50 148.5 72 134 146 102 S245 52 305 102"/><path opacity="0.33" d="M-5 74 C50 149.8 72 130 146 102 S245 58 305 104"/><path opacity="0.36" d="M-5 77 C50 151.1 72 126 146 102 S245 64 305 106"/><path opacity="0.38" d="M-5 80 C50 152.4 72 122 146 102 S245 70 305 108"/><path opacity="0.41" d="M-5 83 C50 153.7 72 118 146 102 S245 76 305 110"/><path opacity="0.43" d="M-5 86 C50 155.0 72 114 146 102 S245 82 305 112"/><path opacity="0.45" d="M-5 89 C50 156.3 72 110 146 102 S245 88 305 114"/><path opacity="0.48" d="M-5 92 C50 157.6 72 106 146 102 S245 94 305 116"/><path opacity="0.50" d="M-5 95 C50 158.9 72 102 146 102 S245 100 305 118"/><path opacity="0.53" d="M-5 98 C50 160.2 72 98 146 102 S245 106 305 120"/><path opacity="0.55" d="M-5 101 C50 161.5 72 94 146 102 S245 112 305 122"/><path opacity="0.57" d="M-5 104 C50 162.8 72 90 146 102 S245 118 305 124"/><path opacity="0.60" d="M-5 107 C50 164.1 72 86 146 102 S245 124 305 126"/><path opacity="0.62" d="M-5 110 C50 165.4 72 82 146 102 S245 130 305 128"/><path opacity="0.65" d="M-5 113 C50 166.7 72 78 146 102 S245 136 305 130"/><path opacity="0.67" d="M-5 116 C50 168.0 72 74 146 102 S245 142 305 132"/></g>
<g fill="none" stroke="#b381ff" stroke-width=".8"><circle cx="150" cy="95" r="68" opacity=".34" stroke-dasharray="1 4"/><circle cx="150" cy="95" r="60" opacity=".44"/><path d="M94 73A60 60 0 0 1 143 35M206 117A60 60 0 0 1 157 155" stroke="#dabaff" stroke-width="1.5"/></g>
<g fill="#e5ceff"><circle cx="94" cy="73" r="2.3"/><circle cx="206" cy="117" r="2.3"/></g>
<g transform="translate(1 0)">
<path fill="#110d21" stroke="#b488ff" stroke-width=".8" d="M101 134L116 98 127 74 143 61 162 60 179 73Q201 78 203 93L180 89 165 97 157 120 130 142 136 123 113 138 120 118Z"/>
<path fill="url(#feather)" d="M101 134L116 98 127 74 143 61 162 60 179 73 153 71 131 91Z"/>
<path fill="#f2e5ff" d="M127 74L143 61 162 60 142 67 116 98Z"/>
<path fill="#8651d4" d="M131 91L153 71 137 95 113 138 120 111Z"/>
<path fill="url(#feather)" d="M113 138L137 95 158 84 142 111Z"/>
<path fill="#573895" d="M130 142L142 111 158 84 165 97 157 120Z"/>
<path fill="#b78cff" d="M130 142L156 103 149 124Z"/>
<path fill="#8756e1" d="M153 71L179 73 163 77 142 79Z"/>
<path fill="#d2afff" d="M179 73Q201 78 203 93L183 83 170 82Z"/>
<path fill="#7e55bb" d="M170 84L183 85 201 92 180 89 165 97Z"/>
<path fill="white" d="M151 80L165 78 158 83Z"/></g></svg>
<div class="name" id="nickname" dir="auto"></div><span id="modes" dir="ltr"></span></div><div class="stats" aria-live="polite"><div class="row"><small><svg viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.7" fill="none" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M7 20V4m-5 5 5-5 5 5m5-5v16m-5-5 5 5 5-5"/></svg><span data-fa="حجم ترافیک" data-en="Traffic">حجم ترافیک</span></small><b id="traffic"></b></div><div class="row"><small><svg viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.7" fill="none" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M7 3v4M17 3v4M3 10h18M5 5h14q2 0 2 2v12q0 2-2 2H5q-2 0-2-2V7q0-2 2-2M8 15l3 3 5-5"/></svg><span data-fa="مدت اعتبار" data-en="Validity">مدت اعتبار</span></small><b id="duration"></b></div><div class="row"><small><svg viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.7" fill="none" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="M9 3h6v6H9zM2 15h6v6H2zM16 15h6v6h-6zM12 9v3M5 15v-3h14v3"/></svg><span data-fa="آی‌پی هم‌زمان" data-en="IP limit">آی‌پی هم‌زمان</span></small><b id="limit"></b></div></div></div></aside></main>
<footer><small><span data-fa="صفر یا خالی یعنی نامحدود" data-en="Zero or blank means unlimited">صفر یا خالی یعنی نامحدود</span></small><div><button id="cancel" type="button"><span data-fa="انصراف" data-en="Cancel">انصراف</span></button><button id="ka-create" type="button" class="primary"><span data-fa="ایجاد کلاینت" data-en="Create client">ایجاد کلاینت</span></button></div></footer>
</div>
</div>

<div class="mo" id="mo-edit" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="mo-box">
    <button class="mo-close" onclick="document.getElementById('mo-edit').classList.remove('show')">✕</button>
    <div class="mo-title" id="et">EDIT INBOUND</div>
    <input type="hidden" id="eu">
    <div class="fg"><label class="fl" for="en2" data-en="Inbound name" data-fa="نام اینباند">Inbound name</label>
      <input class="fi" id="en2" dir="auto" autocomplete="off" required aria-describedby="ki-name-error ki-count-name">
      <div id="ki-name-note"><span id="ki-name-error" role="alert"></span><span id="ki-count-name" dir="ltr"></span></div>
    </div>
    <div class="fg" style="border:1px solid var(--border);border-radius:10px;padding:10px 12px;margin-top:4px">
      <div style="display:flex;align-items:center;gap:8px;margin-bottom:8px">
        <input type="checkbox" id="e_external_enabled" style="width:16px;height:16px;accent-color:var(--gold)" onchange="toggleExternalBox('e')">
        <label for="e_external_enabled" style="font-weight:700;cursor:pointer" data-en="Add External Config" data-fa="کانفیگ خارجی اضافه کن">کانفیگ خارجی اضافه کن</label>
      </div>
      <div id="e_external_box" style="display:none">
        <label class="fl" data-en="External Config (vless:// or trojan://)" data-fa="کانفیگ خارجی (vless:// یا trojan://)">کانفیگ خارجی</label>
        <textarea class="fi" id="e_external_config" rows="8" placeholder="vless://... (هر خط یکی)" style="resize:vertical;font-family:monospace;font-size:11px;width:100%;min-height:160px"></textarea>
      </div>
    </div>
    <div class="fr">
      <div class="fg"><label class="fl" data-en="Traffic Limit" data-fa="محدودیت ترافیک">Traffic Limit</label><input class="fi" id="el" type="number" min="0" step=".1" placeholder="0 = ∞"></div>
      <div class="fg" style="max-width:100px"><label class="fl" data-en="Unit" data-fa="واحد">Unit</label><select class="fs" id="eu2"><option>GB</option></select></div>
    </div>
    <div class="fg ip-field"><label for="ec" class="fl" data-fa="سقف آی‌پی هم‌زمان" data-en="Concurrent IP limit">Concurrent IP limit</label>
      <div class="ip-picks" dir="ltr"><button type="button" data-cap="1" aria-pressed="false">1</button><button type="button" data-cap="2" aria-pressed="false">2</button><button type="button" data-cap="3" aria-pressed="false">3</button><button type="button" data-cap="4" aria-pressed="false">4</button><button type="button" data-cap="5" aria-pressed="false">5</button><button type="button" data-cap="0" aria-pressed="false">∞</button></div>
      <input class="fi" id="ec" type="number" inputmode="numeric" min="0" max="2147483647" step="1" placeholder="0 = ∞" dir="ltr">
      <small data-fa="عدد دلخواه وارد کن. صفر یا خالی یعنی نامحدود. هر آی‌پی در همهٔ نودها یک‌بار شمرده می‌شود." data-en="Enter a custom number. Blank or 0 = unlimited. Each IP counts once across all nodes.">Enter a custom number. Blank or 0 = unlimited. Each IP counts once across all nodes.</small></div>
    <div class="fg"><label class="fl" data-en="Extend Days" data-fa="افزایش روزها">Extend Days</label><input class="fi" id="ed" type="number" min="0" placeholder="0 = no change"></div>
    <div class="fg" style="border:1px solid var(--border);border-radius:10px;padding:10px 12px;margin-top:4px">
      <div style="display:flex;align-items:center;gap:8px;margin-bottom:8px">
        <input type="checkbox" id="e_vless_enabled" style="width:16px;height:16px;accent-color:var(--gold)" onchange="toggleVariantBox('e','vless')">
        <label for="e_vless_enabled" style="font-weight:700;cursor:pointer">VLESS</label>
      </div>
      <div id="e_vless_box">
        <div class="fr">
          <div class="fg">
            <label class="fl" data-en="Transport" data-fa="ترابرد">Transport</label>
            <select class="fs" id="e_vless_transport" onchange="syncAlpnDefault('vless','e_vless_transport','e_vless_alpn')">
              <option value="ws">WebSocket</option>
              <option value="xhttp-packet-up">XHTTP (packet-up)</option>
              <option value="xhttp-stream-up">XHTTP (stream-up)</option>
            </select>
          </div>
          <div class="fg">
            <label class="fl" data-en="Fingerprint" data-fa="فینگرپرینت">Fingerprint</label>
            <select class="fs" id="e_vless_fp">
              <option value="chrome">chrome</option><option value="firefox">firefox</option><option value="safari">safari</option>
              <option value="ios">ios</option><option value="android">android</option><option value="edge">edge</option>
              <option value="360">360</option><option value="qq">qq</option><option value="random">random</option><option value="randomized">randomized</option>
            </select>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="ALPN" data-fa="ALPN">ALPN</label>
          <select class="fs" id="e_vless_alpn">
            <option value="h3">h3</option><option value="h2">h2</option><option value="http/1.1">http/1.1</option>
            <option value="h3,h2,http/1.1">h3,h2,http/1.1</option><option value="h3,h2">h3,h2</option><option value="h2,http/1.1">h2,http/1.1</option>
          </select>
        </div>
      </div>
    </div>
    <div class="fg" style="border:1px solid var(--border);border-radius:10px;padding:10px 12px">
      <div style="display:flex;align-items:center;gap:8px;margin-bottom:8px">
        <input type="checkbox" id="e_trojan_enabled" style="width:16px;height:16px;accent-color:var(--gold)" onchange="toggleVariantBox('e','trojan')">
        <label for="e_trojan_enabled" style="font-weight:700;cursor:pointer">Trojan</label>
      </div>
      <div id="e_trojan_box" style="display:none">
        <div class="fr">
          <div class="fg">
            <label class="fl" data-en="Transport" data-fa="ترابرد">Transport</label>
            <select class="fs" id="e_trojan_transport" onchange="syncAlpnDefault('trojan','e_trojan_transport','e_trojan_alpn')">
              <option value="ws">WebSocket</option>
              <option value="xhttp-packet-up">XHTTP (packet-up)</option>
              <option value="xhttp-stream-up">XHTTP (stream-up)</option>
            </select>
          </div>
          <div class="fg">
            <label class="fl" data-en="Fingerprint" data-fa="فینگرپرینت">Fingerprint</label>
            <select class="fs" id="e_trojan_fp">
              <option value="chrome">chrome</option><option value="firefox">firefox</option><option value="safari">safari</option>
              <option value="ios">ios</option><option value="android">android</option><option value="edge">edge</option>
              <option value="360">360</option><option value="qq">qq</option><option value="random">random</option><option value="randomized">randomized</option>
            </select>
          </div>
        </div>
        <div class="fg">
          <label class="fl" data-en="ALPN" data-fa="ALPN">ALPN</label>
          <select class="fs" id="e_trojan_alpn">
            <option value="h3">h3</option><option value="h2">h2</option><option value="http/1.1">http/1.1</option>
            <option value="h3,h2,http/1.1">h3,h2,http/1.1</option><option value="h3,h2">h3,h2</option><option value="h2,http/1.1">h2,http/1.1</option>
          </select>
        </div>
      </div>
    </div>
    <div class="fg" style="opacity:.6">
      <label class="fl" data-en="Port" data-fa="پورت">Port</label>
      <input class="fi" value="443" readonly style="cursor:not-allowed">
    </div>
    <div style="display:flex;gap:10px;margin-top:16px">
      <button class="btn btn-gold" id="ki-save" onclick="saveEdit()" style="flex:1;justify-content:center;padding:12px" data-en="SAVE" data-fa="ذخیره">SAVE</button>
      <button class="btn btn-danger" onclick="resetTraf()" style="padding:12px" data-en="Reset" data-fa="بازنشانی">Reset</button>
    </div>
  </div>
</div>

<div class="mo" id="mo-qr" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="mo-box" style="max-width:340px">
    <button class="mo-close" onclick="document.getElementById('mo-qr').classList.remove('show')">✕</button>
        <div class="mo-title">کد QR</div>
    <div class="qr-box"><img id="qr-img" src="" alt="QR"></div>
    <div style="display:flex;gap:10px;margin-top:16px;justify-content:center">
      <button class="btn btn-gold btn-sm" onclick="dlQR()" style="padding:10px 16px" data-en="Download" data-fa="دانلود">Download</button>
      <button class="btn btn-ghost btn-sm" onclick="document.getElementById('mo-qr').classList.remove('show')" style="padding:10px 16px" data-en="Close" data-fa="بستن">Close</button>
    </div>
  </div>
</div>

<div class="mo" id="mo-addr" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="mo-box">
    <button class="mo-close" onclick="document.getElementById('mo-addr').classList.remove('show')">✕</button>
    <div class="mo-title" data-en="ADD CLEAN IP" data-fa="افزودن آی‌پی تمیز">ADD CLEAN IP</div>
    <div class="fg"><label class="fl" data-en="IPs / Domains (one per line)" data-fa="آی‌پی‌ها (هر خط یک)">IPs / Domains</label><textarea class="fi" id="na" rows="5" placeholder="8.8.8.8&#10;example.com" style="resize:vertical;font-family:monospace"></textarea></div>
    <button class="btn btn-gold" onclick="addAddrs()" style="width:100%;justify-content:center;margin-top:12px;padding:12px" data-en="ADD ALL" data-fa="افزودن همه">ADD ALL</button>
  </div>
</div>
<div class="mo" id="mo-node" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="mo-box">
    <button class="mo-close" onclick="document.getElementById('mo-node').classList.remove('show')">✕</button>
    <div class="mo-title" id="mo-node-title">ADD NODE</div>

    <input type="hidden" id="node-slot">

    <div class="fg" style="margin-bottom:14px">
      <div id="node-slot-info" style="padding:12px 14px;background:var(--surface3);border:1px solid var(--border);border-radius:10px;font-size:13px;text-align:center">
        <!-- اطلاعات اسلات اینجا نمایش داده می‌شه -->
      </div>
    </div>

    <div class="fg">
      <label class="fl" data-en="Node Name" data-fa="نام نود">نام نود</label>
      <input class="fi" type="text" id="node-name" placeholder="e.g. USA-1">
    </div>

    <div class="fg">
      <label class="fl" data-en="Panel Address" data-fa="آدرس پنل">آدرس پنل</label>
      <input class="fi" type="text" id="node-address" placeholder="https://usa-panel.up.railway.app" style="font-family:monospace;font-size:12px">
      <div style="font-size:10px;color:var(--text3);margin-top:4px" data-en="Full URL of the node panel (with https://)" data-fa="آدرس کامل پنل نود (با https://)">آدرس کامل پنل نود (با https://)</div>
    </div>

    <div class="fg">
      <label class="fl" data-en="API Token" data-fa="توکن API">توکن API</label>
      <input class="fi" type="text" id="node-token" placeholder="nd_xxxxxxxxxxxxxxxxxxx" style="font-family:monospace;font-size:12px">
      <div style="font-size:10px;color:var(--text3);margin-top:4px" data-en="Get this from the node panel's Settings → Panel Role → Copy Token" data-fa="از پنل نود → تنظیمات → نقش پنل → کپی توکن بگیر">از پنل نود: تنظیمات → نقش پنل → کپی توکن</div>
    </div>

    <div id="node-test-result" style="display:none;padding:10px 12px;border-radius:8px;font-size:12px;margin-bottom:10px"></div>

    <div style="display:flex;gap:8px;margin-top:16px">
      <button class="btn btn-gold" onclick="saveNode()" style="flex:1;justify-content:center;padding:12px" id="node-save-btn" data-en="SAVE" data-fa="ذخیره">ذخیره</button>
      <button class="btn btn-ghost" onclick="document.getElementById('mo-node').classList.remove('show')" style="padding:12px" data-en="Cancel" data-fa="انصراف">انصراف</button>
    </div>
  </div>
</div>

<script>
function $(s){return document.querySelector(s)}
function $m(id){return document.getElementById(id)}
function esc(s){return String(s).replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;')}
function protoBadge(variants){
  if(!variants)return 'VLESS';
  const on=[];
  if(variants.vless&&variants.vless.enabled)on.push('VLESS');
  if(variants.trojan&&variants.trojan.enabled)on.push('TROJAN');
  return on.length?on.join('+'):'VLESS';
}

const langMap={
  en:{edit:'Edit',copy:'Copy',sub:'Sub',qr:'QR',del:'Del',gh:'View on GitHub'},
  fa:{edit:'ویرایش',copy:'کپی',sub:'اشتراک',qr:'QR',del:'حذف',gh:'مشاهده در گیت‌هاب'}
};
function tr(key){return(langMap[lang]&&langMap[lang][key])||langMap['en'][key]||key}

let lang='fa';
let theme=localStorage.getItem('theme')||'dark';
let allLinks=[];
let cf='all';
let sData={};
let tChart=null;
let allAddrs=[];
// Delegated lighting also works for newly rendered cards. Never capture pointers or cancel taps.
(function karasuGlow(){
  const root=document.getElementById('dashboard-page');
  const cards='#page-inbounds .d-card,#page-inbounds .m-card,.circle-stat';
  let lit=null, off=0, touch=null;
  function target(el){return el instanceof Element && root.contains(el)?el.closest(cards):null}
  function paint(card){
    clearTimeout(off);
    if(lit===card)return;
    if(lit)lit.classList.remove('kr-lit');
    lit=card;
    if(lit)lit.classList.add('kr-lit');
  }
  function clear(){touch=null;paint(null)}
  root.addEventListener('pointerover',e=>{
    if(e.pointerType!=='touch'&&touch===null)paint(target(e.target));
  },{passive:true});
  root.addEventListener('pointerout',e=>{
    if(e.pointerType!=='touch'&&touch===null)paint(target(e.relatedTarget));
  },{passive:true});
  root.addEventListener('pointerdown',e=>{
    if(!e.isPrimary)return;
    if(e.pointerType==='touch')touch=e.pointerId;
    paint(target(e.target));
  },{passive:true,capture:true});
  window.addEventListener('pointerup',e=>{
    if(e.pointerId!==touch)return;
    touch=null;off=setTimeout(clear,480);
  },{passive:true,capture:true});
  window.addEventListener('pointercancel',clear,{passive:true,capture:true});
  window.addEventListener('blur',clear);
  document.addEventListener('visibilitychange',clear);
})();

let isAuthenticated=false;
let logsWS=null;

function setTheme(t){
  theme=t;
  if(t==='light')document.body.classList.add('light-mode');
  else document.body.classList.remove('light-mode');
  localStorage.setItem('theme',t);
  const icon=t==='light'?'☀️':'🌙';
  const mb=$m('theme-btn-mob');
  const db=$m('theme-btn-desk');
  if(mb)mb.innerHTML=icon;
  if(db)db.innerHTML=icon;
  updChartColors();
}
function toggleTheme(){setTheme(theme==='dark'?'light':'dark')}

function setLang(l){
  lang=l;
  document.querySelectorAll('.lang-en').forEach(e=>e.classList.toggle('active',l==='en'));
  document.querySelectorAll('.lang-fa').forEach(e=>e.classList.toggle('active',l==='fa'));
  document.body.dir=l==='fa'?'rtl':'ltr';
  document.querySelectorAll('[data-en]').forEach(el=>{
    const v=el.getAttribute('data-'+l);
    if(v)el.textContent=v;
  });
  document.querySelectorAll('[data-ph-en]').forEach(el=>{
    const v=el.getAttribute('data-ph-'+l);
    if(v)el.placeholder=v;
  });
  kaUpdate();
  userAnalytics.render();
  filterLinks();
  krShowMeters(krMeterSample);updChartColors();updChart();
}

function connectLogsWS(){
  if(!isAuthenticated)return;
  if(logsWS){try{logsWS.close()}catch(e){}}
  const protocol=location.protocol==='https:'?'wss:':'ws:';
  const token=document.cookie.split('; ').find(r=>r.startsWith('ren_session='))?.split('=')[1];
  if(!token)return;
  logsWS=new WebSocket(`${protocol}//${location.host}/ws/live-logs?token=${token}`);
  logsWS.onmessage=function(e){
    const c=$m('log-container');
    if(c){c.textContent+=e.data+'\n';c.scrollTop=c.scrollHeight}
  };
  logsWS.onerror=function(){$m('log-container').textContent='Connection error. Reconnecting...'};
  logsWS.onclose=function(){setTimeout(connectLogsWS,5000)};
}

// Karasu: the server enforces both the inactivity limit and the original hard expiry.
const panelIdle = (()=>{
  const limit=15*60*1000, batch=10000;
  let end=0, timer=0, pending=0, latest=0, sent=0, generation=0, checking=false;
  function stop(){
    ++generation;clearTimeout(timer);clearTimeout(pending);
    checking=false;end=latest=sent=pending=0;
    document.documentElement.classList.remove('idle-check');
  }
  function arm(ms){
    clearTimeout(timer);
    end=Date.now()+Math.min(limit,Math.max(0,ms));
    timer=setTimeout(check,Math.max(0,end-Date.now()));
  }
  function begin(ms=limit){stop();arm(ms)}
  async function check(){
    if(!isAuthenticated||checking)return;
    // A different tab may still be in use. Hide private UI while checking.
    checking=true;
    document.documentElement.classList.add('idle-check');
    const g=generation;
    const timeout=setTimeout(()=>{if(g===generation&&checking)showLogin()},6000);
    try{
      const res=await fetch('/api/me',{cache:'no-store'});
      const state=await res.json();
      if(g!==generation)return;
      if(!res.ok||!state.authenticated||!(state.idleMs>0)){showLogin();return}
      arm(state.idleMs);
    }catch(_){if(g===generation)showLogin()}
    finally{
      clearTimeout(timeout);
      if(g===generation){checking=false;document.documentElement.classList.remove('idle-check')}
    }
  }
  async function flush(){
    clearTimeout(pending);pending=0;
    if(!isAuthenticated||checking||!latest)return;
    const now=Date.now(), age=Math.max(0,now-latest);
    if(now>=end||age>=limit){check();return}
    const g=generation,eventAt=latest;
    sent=now;
    try{
      const res=await fetch('/api/panel-activity',{method:'POST',keepalive:true,cache:'no-store',
        headers:{'X-Panel-Activity-Ms':String(age)}});
      if(g!==generation)return;
      if(res.status===401){showLogin();return}
      if(!res.ok)throw Error();
      const state=await res.json();
      if(g===generation&&!checking&&eventAt===latest&&Number.isFinite(state.idleMs))
        arm(Math.min(state.idleMs,Math.max(0,eventAt+limit-Date.now())));
    }catch(_){
      if(g===generation&&isAuthenticated&&!pending&&Date.now()<end)
        pending=setTimeout(flush,15000);
    }
  }
  function interaction(e){
    if(!e.isTrusted||!isAuthenticated||checking||document.hidden)return;
    const now=Date.now();
    if(now>=end){check();return}
    latest=now;arm(limit);
    if(now-sent>=batch)flush();
    else if(!pending)pending=setTimeout(flush,batch-(now-sent));
  }
  for(const type of ['pointerdown','pointermove','touchstart','touchmove','keydown','wheel','click'])
    document.addEventListener(type,interaction,{capture:true,passive:true});
  function resume(){if(isAuthenticated&&Date.now()>=end)check()}
  document.addEventListener('visibilitychange',()=>{
    if(document.hidden){if(pending)flush()}else resume();
  });
  window.addEventListener('pagehide',()=>{if(pending)flush()});
  window.addEventListener('focus',resume);
  window.addEventListener('pageshow',e=>{if(e.persisted&&isAuthenticated)check();else resume()});
  return {begin,stop};
})();

// A saved entry alone must never be sufficient to submit this form.
const manualEntry=(()=>{
  const field=$m('login-pw');
  let edited=false;
  function clear(){field.value='';edited=false;field.readOnly=true}
  function unlock(){if(field.readOnly){field.value='';field.readOnly=false}}
  function autoFilled(){return [':autofill',':-webkit-autofill'].some(s=>{try{return field.matches(s)}catch(_){return false}})}
  field.addEventListener('focus',unlock);
  field.addEventListener('pointerdown',unlock);
  field.addEventListener('blur',()=>{if(!field.value)clear()});
  field.addEventListener('input',e=>{
    if(autoFilled()||!e.isTrusted||!['insertText','insertCompositionText','insertFromComposition','insertFromPaste','deleteContentBackward','deleteContentForward','deleteByCut'].includes(e.inputType)){
      field.value='';edited=false;return;
    }
    edited=!!field.value;
    $m('login-err').style.display='none';
  });
  window.addEventListener('pageshow',e=>{if(e.persisted)clear()});
  function ready(){
    if(edited&&field.value&&!autoFilled())return true;
    clear();field.focus();unlock();
    const err=$m('login-err');err.textContent='رمز را خودتان وارد کنید.';err.style.display='block';return false;
  }
  return {clear,ready};
})();

async function checkAuth(){
  try{
    const r=await fetch('/api/me',{cache:'no-store'});
    const d=await r.json();
    if(d.authenticated&&d.idleMs>0)showDashboard(d.idleMs);
    else showLogin();
  }catch(e){showLogin()}
}

function showLogin(){
  isAuthenticated=false;krMetersStop();
  panelIdle.stop();manualEntry.clear();krLogin.reset();krLogin.render();
  if(logsWS){logsWS.onclose=null;logsWS.close();logsWS=null}
  document.querySelectorAll('.mo.show').forEach(el=>el.classList.remove('show'));
  $m('login-err').style.display='none';
  document.documentElement.classList.add('login-scene');
  $m('login-page').classList.remove('login-pending');
  $m('login-page').style.display='';
  $m('dashboard-page').style.display='none';
}

function showDashboard(remaining){
  isAuthenticated=true;
  panelIdle.begin(remaining);manualEntry.clear();krLogin.reset();
  document.documentElement.classList.remove('login-scene');
  $m('login-page').style.display='none';
  $m('dashboard-page').style.display='';
  krMetersSync();
  initChart();
  loadStats();
  loadLinks();
  loadAddrs();
  loadSettings();
  loadPanelRole();
  loadNodes();      
  loadNotifs();
  updateNotifBadge();
  connectLogsWS();
}

let submittingLogin=false;
const krLogin=(()=>{
  const field=$m('login-pw'),eye=$m('kr-eye'),caps=$m('kr-caps'),submit=$m('kr-submit'),err=$m('login-err');
  let until=0, tick=0;
  function reveal(on){
    field.type=on?'text':'password';
    eye.setAttribute('aria-pressed',String(on));
    eye.setAttribute('aria-label',on?'پنهان کردن رمز':'نمایش رمز');
  }
  function mask(){reveal(false);caps.hidden=true}
  function reset(){mask();err.style.display='none'}
  eye.addEventListener('mousedown',e=>e.preventDefault());
  eye.addEventListener('click',()=>{
    if(submittingLogin||until>Date.now())return;
    const start=field.selectionStart, end=field.selectionEnd;
    reveal(field.type==='password');
    field.focus({preventScroll:true});
    if(start!==null)field.setSelectionRange(start,end);
  });
  function checkCaps(e){caps.hidden=!(e.getModifierState&&e.getModifierState('CapsLock'))}
  for(const name of ['keydown','keyup','pointerdown'])field.addEventListener(name,checkCaps);
  field.addEventListener('blur',()=>{caps.hidden=true});
  field.addEventListener('keydown',e=>{
    if(e.key==='Enter'&&!e.isComposing&&!e.repeat){e.preventDefault();doLogin()}
  });
  window.addEventListener('blur',mask);
  window.addEventListener('pagehide',mask);
  document.addEventListener('visibilitychange',()=>{if(document.hidden)mask();else render()});
  function error(message){err.textContent=message;err.style.display='block'}
  function render(){
    clearTimeout(tick);
    const sec=Math.max(0,Math.ceil((until-Date.now())/1000));
    if(until&&!sec){until=0;err.style.display='none'}
    const busy=submittingLogin;
    submit.disabled=busy||sec>0;field.disabled=submit.disabled;eye.disabled=submit.disabled;
    submit.setAttribute('aria-busy',String(busy));submit.toggleAttribute('data-locked',sec>0);
    if(sec){
      const clock=String(Math.floor(sec/60)).padStart(2,'0')+':'+String(sec%60).padStart(2,'0');
      submit.textContent='تلاش مجدد · '+clock;
      tick=setTimeout(render,Math.min(1000,Math.max(1,until-Date.now())));
    }else submit.textContent=busy?'در حال بررسی…':'LOGIN';
  }
  function pause(header){
    const seconds=Number(header);
    until=Date.now()+1000*(Number.isFinite(seconds)&&seconds>0?Math.min(3600,Math.ceil(seconds)):300);
    manualEntry.clear();mask();error('ورود موقتاً محدود شده. بعد از پایان شمارش دوباره تلاش کنید.');render();
  }
  return {mask,reset,render,pause,error,locked:()=>until>Date.now()};
})();

async function doLogin(){
  if(isAuthenticated||submittingLogin||krLogin.locked()||!manualEntry.ready())return;
  submittingLogin=true;
  krLogin.reset();krLogin.render();
  const abort=new AbortController(),timeout=setTimeout(()=>abort.abort(),15000);
  let passed=false;
  try{
    const r=await fetch('/api/login',{method:'POST',cache:'no-store',signal:abort.signal,
      headers:{'Content-Type':'application/json'},body:JSON.stringify({password:$m('login-pw').value})});
    if(r.status===429)krLogin.pause(r.headers.get('Retry-After'));
    else if(r.status===401){manualEntry.clear();krLogin.error('رمز عبور اشتباه است. دوباره وارد کنید.')}
    else if(!r.ok)krLogin.error('سرور نتوانست درخواست ورود را بررسی کند. کمی بعد دوباره تلاش کنید.');
    else{
      const data=await r.json().catch(()=>null);
      if(data&&data.ok===true)passed=true;
      else krLogin.error('پاسخ سرور معتبر نیست. دوباره تلاش کنید.');
    }
  }catch(e){
    krLogin.error(e.name==='AbortError'?'زمان پاسخ سرور به پایان رسید. دوباره تلاش کنید.':'ارتباط با سرور برقرار نشد. اتصال اینترنت را بررسی کنید.');
  }finally{
    clearTimeout(timeout);submittingLogin=false;krLogin.render();
  }
  if(passed)showDashboard();
}

async function doLogout(){
  await fetch('/api/logout',{method:'POST'});
  showLogin();
}

document.querySelectorAll('.nav-item[data-page]').forEach(el=>{
  el.addEventListener('click',()=>switchPage(el.dataset.page));
});

$m('ua-logo').src=document.querySelector('link[rel=icon]').href;
// Consumption analysis shares the existing links poll and client editor.
const userAnalytics=(()=>{
  const root=$m('page-traffic'), el=id=>$m('ua-'+id), tr=kiText;
  const colors=['#68dfbd','#bd9aff','#ffc275','#ff879e','#a1b5ee'];
  const paint=i=>'--c:'+colors[i]+';--wash:'+colors[i]+'15';
  const paths=['M2 12h4l4-9 4 18 4-9h4','M7 20V4m-5 5 5-5 5 5m5-5v16m-5-5 5 5 5-5','M3 17a10 10 0 1 1 18 0M12 13l5-5M6 17h12','M7 3v4M17 3v4M3 10h18M5 5h14q2 0 2 2v12q0 2-2 2H5q-2 0-2-2V7q0-2 2-2M12 13v3l2 1','M14 5l5 5M4 20l5-1L21 7a2 2 0 0 0-5-5L4 14z'];
  const icon=i=>'<svg viewBox="0 0 24 24" aria-hidden="true"><path d="'+paths[i]+'"/></svg>';
  const num=n=>n.toLocaleString(lang==='fa'?'fa-IR':'en-US',{maximumFractionDigits:1});
  const size=n=>'<bdi dir="ltr">'+krSize(n)+'</bdi>';
  const rules={
    all:()=>true,online:u=>u.online,high:u=>u.ratio>=.9,
    soon:u=>u.time>0&&u.time<=3*86400000,zero:u=>!u.use,
    normal:u=>u.use>0&&u.ratio<.9
  };
  const sorts={use:(a,b)=>b.use-a.use,left:(a,b)=>a.left-b.left,
    days:(a,b)=>a.time-b.time,ratio:(a,b)=>b.ratio-a.ratio};
  let rows=[],filter='all',loaded=false,failed=false;
  function labels(){
    return {all:tr('همه','All'),online:tr('آنلاین','Online'),high:tr('مصرف ۹۰٪ و بیشتر','90% used or more'),
      soon:tr('تا ۳ روز اعتبار','Expires in 3 days'),zero:tr('بدون مصرف','No usage'),
      normal:tr('زیر ۹۰٪ یا نامحدود','Below 90% or unlimited')};
  }
  const count=k=>rows.filter(rules[k]).length;
  function render(){
    if(!root.classList.contains('active'))return;
    const now=Date.now(), names=labels();
    rows=allLinks.map(l=>{
      const use=Math.max(0,Number(l.used_bytes)||0),cap=Math.max(0,Number(l.limit_bytes)||0);
      const date=Date.parse(l.expires_at);
      return {uid:l.uuid,name:String(l.label||'—'),use,cap,ratio:cap?use/cap:0,
        left:cap?Math.max(0,cap-use):Infinity,time:Number.isFinite(date)?date-now:Infinity,
        online:l.active_ips==null?null:l.active_ips>0};
    });
    const known=loaded&&rows.every(u=>u.online!==null);
    const total=rows.reduce((s,u)=>s+u.use,0);
    el('notice').textContent=failed?tr('به‌روزرسانی انجام نشد. اعداد ممکن است قدیمی باشند.','Refresh failed. Values may be out of date.'):
      !loaded?tr('در حال دریافت اطلاعات…','Loading…'):!known?tr('وضعیت آنلاین در دسترس نیست.','Online status unavailable.'):'';
    const users=k=>loaded?num(count(k))+tr(' کاربر',' users'):'—';
    const tiles=[
      ['online',tr('کاربران آنلاین','Online users'),known?num(count('online'))+tr(' از ',' of ')+num(rows.length):'—'],
      ['all',tr('مجموع مصرف','Total usage'),loaded?size(total):'—'],
      ['high',names.high,users('high')],['soon',tr('انقضا تا ۳ روز','Expiring in 3 days'),users('soon')]];
    el('tiles').innerHTML=tiles.map(([k,t,val],i)=>`<button type="button" class="tile" style="${paint(i)}" data-jump="${k}"><div class="stat"><div><span>${t}</span><br><b>${val}</b></div><div class="icon">${icon(i)}</div></div></button>`).join('');
    const top=rows.filter(u=>u.use>0).sort(sorts.use).slice(0,8);
    el('bars').innerHTML=top.map((u,i)=>`<div class="rank"><span class="n">${num(i+1)}</span><bdi class="who" dir="auto"></bdi><div class="rail"><i style="width:${100*u.use/top[0].use}%"></i></div><b>${size(u.use)}</b></div>`).join('')||
      '<p class="ua-empty">'+(loaded?tr('هنوز مصرفی ثبت نشده','No usage recorded yet'):'—')+'</p>';
    el('bars').querySelectorAll('.who').forEach((node,i)=>{node.title=top[i].name;kaName(node,top[i].name)});
    el('total').textContent=loaded?num(rows.length):'—';
    let start=0;
    const arcs=[];
    el('legend').innerHTML=['normal','high','zero'].map((k,i)=>{
      const c=[1,2,4][i],n=count(k),end=start+360*n/(rows.length||1);
      if(n){
        const gap=Math.min(2,(end-start)*.08);
        arcs.push(colors[c]+' '+start+'deg '+(end-gap)+'deg,var(--ua-card) '+(end-gap)+'deg '+end+'deg');
      }
      start=end;
      return `<button class="legend" data-jump="${k}" style="${paint(c)}"><span><i class="dot"></i>${names[k]}</span><b>${loaded?num(n):'—'}</b></button>`;
    }).join('');
    el('ring').style.background=arcs.length?'conic-gradient('+arcs.join(',')+')':'var(--ua-rail)';
    table();
  }
  function table(){
    const query=el('search').value.trim().toLowerCase(),names=labels();
    const users=rows.filter(u=>rules[filter](u)&&u.name.toLowerCase().includes(query)).sort(sorts[el('sort').value]);
    el('title').textContent=tr('کاربران','Users')+' · '+(loaded?num(users.length):'—');
    el('filters').innerHTML=Object.keys(names).filter(k=>k!=='normal'||filter===k).map(k=>
      `<button class="${filter===k?'on':''}" aria-pressed="${filter===k}" data-filter="${k}">${names[k]}</button>`).join('');
    const frag=document.createDocumentFragment();
    for(const u of users){
      const c=rules.high(u)?2:u.use?0:4;
      const online=u.online==null?tr('نامشخص','Unknown'):u.online?names.online:tr('آفلاین','Offline');
      const days=u.time===Infinity?tr('بدون انقضا','No expiry'):u.time<=0?tr('منقضی','Expired'):
        num(Math.ceil(u.time/86400000))+tr(' روز',' days');
      const quota=u.cap?size(u.use)+tr(' از ',' of ')+size(u.cap):size(u.use)+' · '+tr('نامحدود','Unlimited');
      const status=!u.use?names.zero:!u.cap?tr('نامحدود','Unlimited'):u.ratio<.001?tr('کمتر از ۰٫۱٪','<0.1%'):num(Math.floor(u.ratio*1000)/10)+tr('٪','%');
      const line=document.createElement('div');
      line.className='line';
      line.innerHTML=`<div class="user"><i class="dot" title="${online}" aria-label="${online}" style="--c:${u.online==null?'#aaaaaa':u.online?colors[0]:'#656476'}"></i><b dir="auto"></b></div>
        <div class="usage" style="${paint(c)}">${quota}${u.cap?'<div class="rail"><i style="width:'+Math.min(100,u.ratio*100)+'%"></i></div>':''}</div>
        <div data-left="${tr('باقی‌مانده','Left')}">${u.cap?size(u.left):tr('نامحدود','Unlimited')}</div>
        <div class="${u.time<=0?'ua-expired':rules.soon(u)?'warn':''}">${days}</div>
        <div class="pill" style="${paint(c)}">${status}</div><button type="button" class="edit">${icon(4)}</button>`;
      const name=line.querySelector('.user b'),edit=line.querySelector('.edit');
      kaName(name,u.name);name.title=u.name;
      edit.title=tr('ویرایش ','Edit ')+u.name;
      edit.setAttribute('aria-label',edit.title);edit.onclick=()=>showEditMo(u.uid);
      frag.appendChild(line);
    }
    const list=el('rows');
    list.textContent='';list.appendChild(frag);
    el('empty').hidden=users.length>0;
    el('empty').textContent=!loaded?'—':filter==='online'&&rows.some(u=>u.online==null)?tr('وضعیت آنلاین در دسترس نیست','Online status unavailable'):
      rows.length?tr('کاربری با این مشخصات پیدا نشد.','No matching users.'):tr('هنوز کلاینتی ایجاد نشده.','No clients yet.');
  }
  root.addEventListener('click',e=>{
    const b=e.target.closest('button[data-filter],button[data-jump]');
    if(!b)return;
    filter=b.dataset.jump||b.dataset.filter;
    if(b.dataset.jump){
      el('search').value='';
      el('sort').value=filter==='high'?'ratio':filter==='soon'?'days':'use';
    }
    table();
    if(b.dataset.jump)el('list').scrollIntoView({behavior:'smooth',block:'start'});
  });
  el('search').oninput=table;el('sort').onchange=table;
  el('reset').onclick=()=>{filter='all';el('search').value='';el('sort').value='use';table()};
  return {render,update(ok){failed=!ok;if(ok)loaded=true;render()}};
})();

function switchPage(id){
  $m('page-traffic').parentElement.classList.toggle('ua-open',id==='traffic');
  if(id==='inbounds'&&!kiWatching)kiRefresh();
  document.querySelectorAll('.page').forEach(p=>p.classList.remove('active'));
  const target=$m('page-'+id);
  if(target)target.classList.add('active');
  if(id==='traffic')userAnalytics.render();
  krMetersSync();
  document.querySelectorAll('.nav-item').forEach(n=>n.classList.toggle('active',n.dataset.page===id));
}

function toast(msg,err=false){
  const t=$m('toast');
  t.textContent=msg;
  t.className='toast'+(err?' err':'')+' show';
  clearTimeout(t._hide);
  t._hide=setTimeout(()=>t.classList.remove('show'),3000);
}

function fmtB(b){
  if(!b||b===0)return'0 B';
  return b>=1073741824?(b/1073741824).toFixed(2)+' GB':
         b>=1048576?(b/1048576).toFixed(2)+' MB':(b/1024).toFixed(1)+' KB';
}
function fmtLim(b){
  if(!b||b===0)return'∞';
  const g=b/1073741824;
  return(g%1===0?g.toFixed(0):g.toFixed(1))+' GB';
}
function fmtExp(ea){
  if(!ea||ea===0)return'∞';
  const d=new Date(ea)-new Date();
  if(d<=0)return'Expired';
  const days=Math.floor(d/86400000);
  if(days>0)return days+'d';
  const hours=Math.floor(d/3600000);
  if(hours>0)return hours+'h';
  return Math.floor(d/60000)+'m';
}

function setFilter(filter,el){
  cf=filter;
  document.querySelectorAll('.chip').forEach(c=>c.classList.remove('active'));
  if(el)el.classList.add('active');
  filterLinks();
}

function filterLinks(){
  const q=($m('srch')?.value||'').toLowerCase();
  let r=allLinks;
  if(cf==='active')r=r.filter(l=>l.active);
  else if(cf==='off')r=r.filter(l=>!l.active);
  if(q)r=r.filter(l=>l.label.toLowerCase().includes(q)||l.uuid.toLowerCase().includes(q));
  renderLinks(r);
}

function processAlerts(){
  const alertsList=$m('alerts-list');
  const alertsBox=$m('alerts-box');
  alertsList.innerHTML='';
  let alertCount=0;

  allLinks.forEach(l=>{
    const u=l.used_bytes||0;
    const lim=l.limit_bytes||0;
    const pct=lim>0?(u/lim)*100:0;
    if(lim>0&&pct>=90){
      alertCount++;
      alertsList.innerHTML+=`<div class="alert-item"><span style="font-weight:600">🔴 '${esc(l.label)}' near limit:</span><span>${pct.toFixed(1)}% Used</span></div>`;
    }
    if(l.expires_at){
      const diff=new Date(l.expires_at)-new Date();
      const days=diff/86400000;
      if(days>0&&days<=3){
        alertCount++;
        alertsList.innerHTML+=`<div class="alert-item"><span style="font-weight:600">🟡 '${esc(l.label)}' expiring soon:</span><span>${days.toFixed(1)} Days</span></div>`;
      }
    }
  });
  alertsBox.style.display=alertCount>0?'block':'none';

}

// A single responsive card grid, shared by mobile and desktop.
function kiIcon(key){
  const d={usage:'M2 13h5l4-10 4 17 3-7h4',ips:'M12 2l8 4.8v9.5L12 22l-8-5.7V6.8z M8 12l3 3 5-6',clock:'M12 3a9 9 0 1 0 .01 0M12 7v6l4 2',copy:'M8 8h13v13H8zM16 5V3H3v13h2',sub:'M9 15l6-6M13 5l1-1a4.4 4.4 0 1 1 6 6l-3 3a4.4 4.4 0 0 1-6 .2M11 19l-1 1a4.4 4.4 0 1 1-6-6l3-3a4.4 4.4 0 0 1 6-.2',edit:'M4 16L17 3l4 4-13 13H4zM14 6l4 4M14 20h7',qr:'M3 3h6v6H3zM15 3h6v6h-6zM3 15h6v6H3zM14 14h3v3h4M14 20h1M21 21h-2M21 13v1',more:'M5 12h.4M12 12h.4M19 12h.4',del:'M3 6h18M9 6V3h6v3M6 6l1 15h10l1-15M10 10v7m4-7v7'}[key];
  return `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${key==='more'?3:1.75}" stroke-linecap="square" stroke-linejoin="miter"><path d="${d}"/></svg>`;
}
let kiWatching=false,kiTicket=0,kiPoll,kiHide;
function kiBusy(on){
  const b=$m('ki-refresh');b.disabled=on;b.setAttribute('aria-busy',String(on));
}
function kiNote(fa,en,warn=false){
  const e=$m('ki-sync-status');e.dataset.fa=fa;e.dataset.en=en;
  e.textContent=kiText(fa,en);e.classList.toggle('warn',warn);
}
async function kiRefresh(start=false){
  if(start&&kiWatching)return;
  const ticket=++kiTicket;clearTimeout(kiPoll);
  if(start){
    clearTimeout(kiHide);kiWatching=true;kiBusy(true);
    kiNote('در حال بررسی نودها…','Checking nodes…');
  }
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),15000);
  try{
    const r=await fetch('/api/inbounds/refresh',{method:start?'POST':'GET',cache:'no-store',signal:controller.signal,headers:{'X-Karasu-Action':'refresh'}});
    if(ticket!==kiTicket)return;
    if(r.status===401){kiWatching=false;showLogin();return}
    if(!r.ok)throw Error();
    const d=await r.json();
    if(ticket!==kiTicket)return;
    if(d.status==='running'){
      clearTimeout(kiHide);
      kiWatching=true;kiBusy(true);
      const n=d.synced+d.failed+d.skipped;
      if(d.total)kiNote(`همگام‌سازی با نودها: ${n} از ${d.total}`,`Syncing with nodes: ${n} of ${d.total}`);
      else kiNote('در حال بررسی نودها…','Checking nodes…');
      kiPoll=setTimeout(()=>kiRefresh(),1200);return;
    }
    if(!kiWatching)return;
    if(d.status!=='done')throw Error();
    kiWatching=false;
    if(!d.users)kiNote('اینباندی برای به‌روزرسانی وجود ندارد.','No inbounds to update.',true);
    else if(!d.nodes)kiNote('ابتدا یک نود فعال اضافه کنید.','Add an enabled node first.',true);
    else if(d.failed||d.skipped){
      const slots=d.failed_slots.join(', ');
      const fa=`${d.synced} از ${d.total} ارسال موفق بود.`+
        (d.skipped?` ${d.skipped} مورد به‌دلیل حذف اینباند رد شد.`:'')+
        (d.failed?` اتصال نود ${slots} را بررسی کنید و دوباره بزنید.`:'');
      const en=`${d.synced} of ${d.total} synced.`+
        (d.skipped?` ${d.skipped} skipped after deletion.`:'')+
        (d.failed?` Check node(s) ${slots} and retry.`:'');
      kiNote(fa,en,true);
    }else kiNote(`${d.users} اینباند با ${d.nodes} نود همگام شد. با تازه‌سازی ساب، کانفیگ‌ها دریافت می‌شوند.`,`${d.users} inbounds synced with ${d.nodes} nodes. Refresh subscriptions to receive the configs.`);
    loadLinks();clearTimeout(kiHide);kiHide=setTimeout(()=>kiNote('',''),d.failed?30000:10000);
  }catch(e){
    if(ticket!==kiTicket)return;
    if(kiWatching)kiNote('نتیجه دریافت نشد. اتصال را بررسی کنید و دوباره بزنید.','Could not confirm the result. Check the connection and retry.',true);
    kiWatching=false;
  }finally{clearTimeout(timer);if(ticket===kiTicket)kiBusy(kiWatching)}
}
function ipPick(el){
  el.closest('.ip-field').querySelectorAll('[data-cap]').forEach(b=>b.setAttribute('aria-pressed',String(el.validity.valid&&Number(el.value)===Number(b.dataset.cap))));
}
document.querySelectorAll('.ip-field input#nc,.ip-field input#ec').forEach(el=>{
  el.addEventListener('input',()=>ipPick(el));
  el.closest('.ip-field').querySelectorAll('[data-cap]').forEach(b=>b.addEventListener('click',()=>{el.value=b.dataset.cap;el.dispatchEvent(new Event('input',{bubbles:true}))}));
  ipPick(el);
});
function kiText(fa,en){return lang==='fa'?fa:en}
function kiExpires(value){
  if(!value)return kiText('بدون انقضا','No expiry');
  const ms=Date.parse(value)-Date.now();if(!Number.isFinite(ms))return '–';
  if(ms<=0)return kiText('منقضی','Expired');
  const [unit,label]=ms>=86400000?[86400000,kiText('روز','d')]:ms>=3600000?[3600000,kiText('ساعت','h')]:[60000,kiText('دقیقه','min')];
  return Math.ceil(ms/unit).toLocaleString(lang==='fa'?'fa-IR':'en-US')+' '+label;
}
function kiDismiss(focus=false){
  const open=document.querySelector('#dcards .ki-more[aria-expanded=true]');if(!open)return;
  open.setAttribute('aria-expanded','false');open.nextElementSibling.hidden=true;if(focus)open.focus();
}
function renderLinks(links){
  const grid=$m('dcards'),empty=$m('lempty');
  $m('ki-count').textContent=allLinks.length.toLocaleString(lang==='fa'?'fa-IR':'en-US');
  empty.style.display=links.length?'none':'block';empty.textContent=empty.getAttribute('data-'+lang);
  const ord=new Map(allLinks.map((item,i)=>[item.uuid,allLinks.length-i]));
  const previous=new Map(Array.from(grid.children,e=>[e.dataset.uid,e]));
  links.forEach((l,idx)=>{
    const uid=l.uuid,used=l.used_bytes||0,limit=l.limit_bytes||0,current=l.active_ips,max=l.max_connections||0;
    const ipState=current==null?'':max&&current>=max?'ki-alert':max&&current>0&&current===max-1?'ip-warn':'ip-ok';
    const pct=limit?Math.min(100,100*used/limit):0;
    const level=!limit?'free':pct>=85?'high':pct>=60?'warn':'low';
    const status=l.active?kiText('فعال','Active'):kiText('غیرفعال','Off');
    const name=esc(String(l.label).replaceAll('&','&amp;'));
    let card=previous.get(uid);previous.delete(uid);
    if(!card){card=document.createElement('article');card.className='d-card ki-card';card.dataset.uid=uid}
    if(grid.children[idx]!==card)grid.insertBefore(card,grid.children[idx]||null);
    const action=(k,label)=>`<button type="button" class="ki-action ki-${k}" data-ki="${k}">${kiIcon(k)}${label}</button>`;
    const content=`<div class="ki-head"><div class="ki-identity"><span class="ki-index" dir="ltr">#${ord.get(uid)}</span><bdi class="ki-name" dir="auto" title="${name}">${name}</bdi><span class="ki-proto" dir="ltr">${protoBadge(l.variants)}</span></div>
      <div class="ki-switch"><span>${status}</span><button type="button" role="switch" aria-checked="${!!l.active}" aria-label="${kiText('فعال‌سازی','Enable')} ${name}" class="toggle ${l.active?'on':''}" data-ki="toggle"></button></div></div>
      <div class="ki-line"><span class="ki-label">${kiIcon('usage')}${kiText('مصرف','Used')}</span><bdi class="ki-num" dir="ltr">${krSize(used)} <small>/ ${limit?krSize(limit):'∞'}</small></bdi></div>
      <div class="ki-bar" data-level="${level}" title="${limit?pct.toFixed(1)+'%':kiText('نامحدود','Unlimited')}"><i style="width:${pct}%"></i></div>
      <div class="ki-info"><div class="ki-cell"><span class="ki-label">${kiIcon('ips')}${kiText('آی‌پی آنلاین','Online IPs')}</span><b dir="ltr" class="${ipState}" title="${current==null?kiText('آمار در دسترس نیست','Activity unavailable'):kiText('آی‌پی‌های دارای ترافیک در ۳۰ ثانیهٔ اخیر / سقف تنظیم‌شده','IPs with traffic in the last 30 seconds / configured limit')}">${current==null?'—':Number(current)} / ${max||'∞'}</b></div>
      <div class="ki-cell"><span class="ki-label">${kiIcon('clock')}${kiText('انقضا','Expiry')}</span><b class="${l.expires_at&&Date.parse(l.expires_at)<=Date.now()?'ki-alert':''}">${kiExpires(l.expires_at)}</b></div></div>`;
    // Keep action buttons and any open menu mounted during periodic stats updates.
    if(!card.lastElementChild){
      card.innerHTML=`<div class="ki-data"></div><div class="ki-actions"></div>`;
    }
    if(card._data!==content){
      const focused=!!document.activeElement&&document.activeElement===card.querySelector('.toggle');
      card.firstElementChild.innerHTML=content;card._data=content;
      kaName(card.querySelector('.ki-name'),String(l.label));
      const toggle=card.querySelector('.toggle');toggle.dataset.uid=uid;
      if(focused)toggle.focus({preventScroll:true});
    }
    if(card.lang!==lang){
      card.lang=lang;card.lastElementChild.innerHTML=action('copy',tr('copy'))+action('sub',tr('sub'))+action('qr','QR')+action('edit',tr('edit'))+
        `<button type="button" data-ki="more" class="ki-action ki-more" aria-label="${kiText('گزینه‌های بیشتر','More options')}" aria-expanded="false">${kiIcon('more')}</button><div class="ki-pop" hidden>${action('del',kiText('حذف اینباند','Delete inbound'))}</div>`;
    }
  });
  previous.forEach(el=>el.remove());processAlerts();
}
$m('dcards').addEventListener('click',event=>{
  const btn=event.target.closest('[data-ki]');if(!btn)return;
  const uid=btn.closest('.ki-card').dataset.uid,l=allLinks.find(x=>x.uuid===uid);if(!l)return;
  const expanded=btn.getAttribute('aria-expanded')==='true';kiDismiss();
  switch(btn.dataset.ki){
    case 'more':if(!expanded){btn.setAttribute('aria-expanded','true');btn.nextElementSibling.hidden=false}break;
    case 'toggle':togLink(btn);break;
    case 'copy':cpLink((l.vless_links||[]).join('\n'));break;
    case 'sub':cpSub(uid);break;
    case 'qr':showQR((l.vless_links||[])[0]||'');break;
    case 'edit':showEditMo(uid);break;
    case 'del':btn.parentElement.previousElementSibling.focus();delLink(uid);break;
  }
});
document.addEventListener('click',e=>{if(!e.target.closest('#dcards [data-ki]'))kiDismiss()});
document.addEventListener('keydown',e=>{if(e.key==='Escape')kiDismiss(true)});
document.addEventListener('focusin',e=>{if(!e.target.closest('.ki-actions:has(.ki-more[aria-expanded=true])'))kiDismiss()});

async function togLink(el){
  const uid=el.dataset.uid;
  const l=allLinks.find(x=>x.uuid===uid);
  if(!l)return;
  const na=!l.active;
  try{
    const r=await fetch('/api/links/'+uid,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({active:na})});
    if(!r.ok)throw new Error();
    l.active=na;filterLinks();loadStats();
  }catch(e){toast('Failed to toggle',true)}
}

// The prefix is stored as Unicode in the API and drawn from local SVGs in the UI.
const kaModal=$m('mo-add');
const kaFlags=Array.from(kaModal.querySelectorAll('[data-flag]'));
const kaPlans=kaModal.querySelectorAll('[data-plan]');
const kaLimits=['nv','nd','nc'].map($m);
let kaFlag='';
function kaName(el,label){
  el.textContent='';
  const b=kaFlags.find(btn=>label.startsWith(btn.dataset.flag));
  if(b){
    const svg=b.querySelector('svg').cloneNode(true);
    el.append(svg);
    label=label.slice(b.dataset.flag.length).trimStart();
  }
  el.append(document.createTextNode(label));
}
function kaLabel(){
  return (kaFlag?kaFlag+' ':'')+($m('nl').value.trim()||'New Link');
}
function kaTab(advanced){
  $m('general').hidden=advanced;
  $m('more').hidden=!advanced;
  $m('basic').setAttribute('aria-pressed',String(!advanced));
  $m('tech').setAttribute('aria-pressed',String(advanced));
  kaModal.querySelector('main').scrollTop=0;
}
function kaUpdate(){
  const vals=kaLimits.map(el=>Number(el.value));
  const unit=$m('nu').value;
  const units=[unit==='GB'?kiText('گیگ','GB'):kiText('مگ','MB'),kiText('روز','days'),kiText('آی‌پی','IP')];
  kaPlans.forEach(btn=>btn.setAttribute('aria-pressed',String(
    kaLimits.every(el=>el.validity.valid)&&kaLimits.some(el=>el.value!=='')&&
    vals.join(',')===btn.dataset.plan&&(unit==='GB'||!vals[0]))));
  kaFlags.forEach(btn=>{
    btn.title=btn.getAttribute('data-title-'+lang);
    btn.setAttribute('aria-label',btn.title);
    btn.setAttribute('aria-pressed',String(btn.dataset.flag===kaFlag));
  });
  const prefix=$m('ka-prefix');
  prefix.hidden=!kaFlag;
  prefix.title=kiText('حذف پرچم','Remove flag');
  prefix.setAttribute('aria-label',prefix.title);
  kaName(prefix,kaFlag);
  kaName($m('nickname'),kaLabel());
  ['traffic','duration','limit'].forEach((id,i)=>{
    $m(id).textContent=!kaLimits[i].validity.valid?'—':vals[i]?
      vals[i].toLocaleString(lang==='fa'?'fa-IR':'en-US',{maximumFractionDigits:10})+' '+units[i]:
      kiText('نامحدود','Unlimited');
  });
  $m('modes').textContent=[$m('n_vless_enabled').checked?'VLESS':'',
    $m('n_trojan_enabled').checked?'Trojan':'',
    $m('n_external_enabled').checked&&$m('n_external_config').value.trim()?'External':''].filter(Boolean).join(' + ')||'—';
  $m('close').setAttribute('aria-label',kiText('بستن','Close'));
}
function showAddMo(){
  kaModal.classList.add('show');
  kaTab(false);kaUpdate();
  $m('nl').focus({preventScroll:true});
}
function kaClose(){kaModal.classList.remove('show')}
$m('close').onclick=$m('cancel').onclick=kaClose;
$m('basic').onclick=()=>kaTab(false);
$m('tech').onclick=()=>kaTab(true);
kaModal.addEventListener('keydown',e=>{if(e.key==='Escape')kaClose()});
kaFlags.forEach(btn=>btn.onclick=()=>{
  kaFlag=kaFlag===btn.dataset.flag?'':btn.dataset.flag;
  kaUpdate();$m('nl').focus({preventScroll:true});
});
$m('ka-prefix').onclick=()=>{kaFlag='';kaUpdate();$m('nl').focus()};
$m('nl').addEventListener('input',e=>{
  const b=kaFlags.find(btn=>e.target.value.startsWith(btn.dataset.flag));
  if(b){kaFlag=b.dataset.flag;e.target.value=e.target.value.slice(kaFlag.length).trimStart()}
});
kaPlans.forEach(btn=>btn.onclick=()=>{
  const values=btn.dataset.plan.split(',');
  kaLimits.forEach((el,i)=>el.value=values[i]);
  $m('nu').value='GB';ipPick($m('nc'));kaUpdate();
});
for(const proto of ['vless','trojan']){
  $m('n_'+proto+'_enabled').onchange=()=>toggleVariantBox('n',proto);
}
kaModal.addEventListener('input',kaUpdate);
kaModal.addEventListener('change',kaUpdate);
$m('ka-create').onclick=async function(){
  if(this.disabled)return;
  this.disabled=true;
  try{await createLink()}finally{this.disabled=false}
};


// وقتی transport یک بلاک (vless یا trojan) عوض شد، ALPN همون بلاک رو به پیش‌فرضش ببر
const ALPN_DEFAULTS={
  'vless-ws':'http/1.1','vless-xhttp-packet-up':'h2,http/1.1','vless-xhttp-stream-up':'h2,http/1.1',
  'trojan-ws':'http/1.1','trojan-xhttp-packet-up':'h2,http/1.1','trojan-xhttp-stream-up':'h2,http/1.1',
};
function syncAlpnDefault(auth,transportId,alpnId){
  const key=auth+'-'+$m(transportId).value;
  $m(alpnId).value=ALPN_DEFAULTS[key]||'http/1.1';
}
    function toggleExternalBox(prefix) {{
        const cb = document.getElementById(prefix + '_external_enabled');
        const box = document.getElementById(prefix + '_external_box');
        if(cb && box) box.style.display = cb.checked ? '' : 'none';
    }}
function toggleVariantBox(prefix,auth){
  $m(prefix+'_'+auth+'_box').style.display=$m(prefix+'_'+auth+'_enabled').checked?'':'none';
}
function readVariantFields(prefix,auth){
  return {
    [auth+'_enabled']: $m(prefix+'_'+auth+'_enabled').checked,
    [auth+'_transport']: $m(prefix+'_'+auth+'_transport').value,
    [auth+'_fingerprint']: $m(prefix+'_'+auth+'_fp').value,
    [auth+'_alpn']: $m(prefix+'_'+auth+'_alpn').value,
  };
}
function fillVariantFields(prefix,auth,variant){
  $m(prefix+'_'+auth+'_enabled').checked=!!(variant&&variant.enabled);
  $m(prefix+'_'+auth+'_transport').value=(variant&&variant.transport)||'ws';
  $m(prefix+'_'+auth+'_fp').value=(variant&&variant.fingerprint)||'chrome';
  $m(prefix+'_'+auth+'_alpn').value=(variant&&variant.alpn)||ALPN_DEFAULTS[auth+'-ws'];
  toggleVariantBox(prefix,auth);
}

async function createLink(){
  const label=kaLabel();
  if(Array.from(label).length>60){kaTab(false);toast(kiText('نام با پرچم حداکثر ۶۰ نویسه است','Maximum 60 characters including flag'),true);return}
  for(const id of ['nv','nd','nc']){
    if(!$m(id).checkValidity()){kaTab(false);$m(id).reportValidity();return}
  }
  if(!label){toast('نام الزامی است',true);return}
  if(!$m('n_vless_enabled').checked && !$m('n_trojan_enabled').checked){kaTab(false);toast(kiText('حداقل یک پروتکل انتخاب کن','Select at least one protocol'),true);return}
  const v=parseFloat($m('nv').value)||0;
  if(!$m('nc').reportValidity())return;
  const mc=Number($m('nc').value);
  const days=parseInt($m('nd').value)||0;
  const extEnabled=$m('n_external_enabled')?.checked;
  const extConfig=extEnabled ? ($m('n_external_config')?.value||'').trim() : '';
  if(extConfig && !/^(vless|trojan):\/\//.test(extConfig)){kaTab(true);toast(kiText('کانفیگ خارجی نامعتبر است','Invalid external config'),true);return}
  const body=Object.assign({label,limit_value:v,limit_unit:$m('nu').value,max_connections:mc,days_valid:days,external_config:extConfig},readVariantFields('n','vless'),readVariantFields('n','trojan'));
  try{
    const r=await fetch('/api/links',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    if(!r.ok)throw new Error();
    toast('Created');
    kaFlag='';$m('nu').value='GB';$m('nl').value='';$m('nv').value='';$m('nc').value='';ipPick($m('nc'));$m('nd').value='';
    $m('n_external_enabled').checked=false;
    $m('n_external_config').value='';
    $m('n_external_box').style.display='none';
    $m('mo-add').classList.remove('show');
    await loadLinks();await loadStats();
  }catch(e){toast('Error creating link',true)}
}

let kiInitial=null;
function kiNameError(message=''){
  $m('en2').setAttribute('aria-invalid',String(!!message));
  $m('ki-name-error').textContent=message;
  $m('ki-count-name').textContent=Array.from($m('en2').value.trim()).length+' / 60';
  if(message)$m('en2').focus();
}
$m('en2').addEventListener('input',()=>kiNameError());
$m('en2').addEventListener('keydown',e=>{if(e.key==='Enter'&&!e.isComposing){e.preventDefault();saveEdit()}});
function kiFields(){
  return {label:$m('en2').value.trim(),limit_value:parseFloat($m('el').value)||0,
    max_connections:Number($m('ec').value),
    external_config:$m('e_external_enabled').checked?$m('e_external_config').value.trim():'',
    ...readVariantFields('e','vless'),...readVariantFields('e','trojan')};
}
function showEditMo(uid){
  const l=allLinks.find(x=>x.uuid===uid);if(!l)return;
  $m('eu').value=uid;$m('en2').value=l.label;kiNameError();
  $m('el').value=l.limit_bytes>0?(l.limit_bytes/1073741824):'';
  $m('ec').value=l.max_connections>0?l.max_connections:'';ipPick($m('ec'));$m('ed').value='';
  $m('e_external_enabled').checked=!!l.external_config;
  $m('e_external_config').value=l.external_config||'';toggleExternalBox('e');
  const variants=l.variants||{};
  fillVariantFields('e','vless',variants.vless);fillVariantFields('e','trojan',variants.trojan);
  kiInitial=kiFields();
  $m('et').textContent=kiText('ویرایش اینباند','Edit inbound');
  const modal=$m('mo-edit');modal.classList.add('show');modal.querySelector('.mo-box').scrollTop=0;
  if(matchMedia('(pointer:fine)').matches)$m('en2').focus({preventScroll:true});
}
async function saveEdit(){
  const uid=$m('eu').value,save=$m('ki-save'),modal=$m('mo-edit');
  if(!kiInitial||save.disabled||!$m('ec').reportValidity())return;
  const current=kiFields(),label=current.label;
  if(!label)return kiNameError(kiText('نام اینباند را وارد کن.','Enter a name.'));
  if(Array.from(label).length>60)return kiNameError(kiText('نام باید حداکثر ۶۰ نویسه باشد.','Use up to 60 characters.'));
  if(!current.vless_enabled&&!current.trojan_enabled){toast(kiText('حداقل یک پروتکل را فعال کن.','Choose a protocol.'),true);return}
  const body={};
  for(const [key,value] of Object.entries(current))if(value!==kiInitial[key])body[key]=value;
  if('limit_value' in body)body.limit_unit='GB';
  const days=parseInt($m('ed').value,10)||0;if(days>0)body.days_valid=days;
  if(body.external_config&&!/^(vless|trojan):\/\//.test(body.external_config)){toast(kiText('کانفیگ خارجی نامعتبر است','Invalid external config'),true);return}
  if(!Object.keys(body).length){modal.classList.remove('show');return}
  save.disabled=true;
  try{
    const r=await fetch('/api/links/'+uid,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    if(!r.ok){
      if(r.status===409)return kiNameError(kiText('این نام قبلاً استفاده شده، نام دیگری انتخاب کن.','This name is taken.'));
      if(r.status===400&&(await r.json().catch(()=>({}))).detail==='invalid_label')return kiNameError(kiText('از حروف، عدد، فاصله، پرچم یا نقطه، خط تیره و زیرخط استفاده کن.','Use letters, digits, spaces, flags, dots, dashes or underscores.'));
      throw Error();
    }
    if($m('eu').value===uid)modal.classList.remove('show');
    if(body.label&&$m('srch').value&&!label.toLowerCase().includes($m('srch').value.toLowerCase()))$m('srch').value='';
    await loadLinks();toast(kiText('تغییرات ذخیره شد','Changes saved'));
  }catch(e){toast(kiText('ذخیره انجام نشد. دوباره تلاش کن.','Could not save changes.'),true)}finally{save.disabled=false}
}

async function resetTraf(){
  const uid=$m('eu').value;
  if(!confirm('Reset traffic for this inbound?'))return;
  try{
    const r=await fetch('/api/links/'+uid,{method:'PATCH',headers:{'Content-Type':'application/json'},body:JSON.stringify({reset_usage:true})});
    if(!r.ok)throw new Error();
    toast('Traffic reset');await loadLinks();
  }catch(e){toast('Error resetting',true)}
}

async function delLink(uid){
  const entry=allLinks.find(l=>l.uuid===uid);if(!entry)return;
  if(!confirm(kiText(`اینباند «${entry.label}» حذف شود؟ این کار قابل بازگشت نیست.`,`Delete “${entry.label}”? This cannot be undone.`)))return;
  try{
    const r=await fetch('/api/links/'+uid,{method:'DELETE'});
    if(!r.ok)throw new Error();
    toast(kiText('اینباند حذف شد','Deleted'));await loadLinks();await loadStats();
  }catch(e){toast('Error deleting',true)}
}

function cpLink(txt){
  if(!txt){toast('No link to copy',true);return}
        navigator.clipboard.writeText(txt).then(()=>toast('کپی شد!')).catch(()=>toast('کپی نشد',true));
}

async function cpSub(uid){
  try{
    await navigator.clipboard.writeText('https://'+location.host+'/sub/'+uid);
    toast('Sub URL copied!');
  }catch(e){toast('Failed to copy',true)}
}

function showQR(txt){
  if(!txt){toast('No QR data',true);return}
  $m('qr-img').src='https://api.qrserver.com/v1/create-qr-code/?size=280x280&data='+encodeURIComponent(txt);
  $m('mo-qr').classList.add('show');
}

function dlQR(){
  const a=document.createElement('a');
  a.href=$m('qr-img').src;a.download='エムエムディー-qr.png';a.click();
}

async function loadSettings(){
  try{
    const r=await fetch('/api/settings');
    if(r.ok){const d=await r.json();
      $m('tg-token').value=d.telegram_token||'';
      $m('tg-admin-id').value=d.telegram_admin_id||'';
      if($m('rw-tg-token'))$m('rw-tg-token').value=d.telegram_token||'';
      if($m('rw-tg-admin'))$m('rw-tg-admin').value=d.telegram_admin_id||'';
      if($m('rw-token'))$m('rw-token').value=d.railway_token||'';
      if($m('rw-tg-notify-conn'))$m('rw-tg-notify-conn').checked=!!d.notify_connections;
    }
  }catch(e){}
}

async function saveSettings(){
  const tok=$m('tg-token').value.trim();
  const adm=$m('tg-admin-id').value.trim();
  try{
    const r=await fetch('/api/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({telegram_token:tok,telegram_admin_id:adm})});
    if(r.ok)toast('Bot settings saved & restarted');
    else toast('Failed to save settings',true);
  }catch(e){toast('Error saving settings',true)}
}

async function saveAllSettings(){
  const tok=($m('rw-tg-token')?.value||'').trim();
  const adm=($m('rw-tg-admin')?.value||'').trim();
  const rwt=($m('rw-token')?.value||'').trim();
  const notifyConn=!!($m('rw-tg-notify-conn')?.checked);
  try{
    const r=await fetch('/api/settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({telegram_token:tok,telegram_admin_id:adm,railway_token:rwt,notify_connections:notifyConn})});
    if(r.ok)toast('All settings saved');
    else toast('Failed to save settings',true);
  }catch(e){toast('Error saving settings',true)}
}

// ── Node Management ─────────────────────────────────────────────────────

async function loadNodes(){
  try{
    const r = await fetch('/api/nodes');
    if(!r.ok){
      console.error('Failed to load nodes:', r.status);
      return;
    }
    const d = await r.json();
    renderNodesList(d.nodes || []);
    
    // آپدیت badge
    const usedCount = (d.nodes || []).filter(n => n.address).length;
    const badge = $m('nodes-badge');
    if(badge){
      if(usedCount > 0){
        badge.style.display = '';
        badge.textContent = usedCount + '/5';
      }else{
        badge.style.display = 'none';
      }
    }
  }catch(e){
    console.error('Error loading nodes:', e);
  }
}

function renderNodesList(nodes){
  const el = $m('nodes-list');
  if(!el) return;
  
  if(!nodes || !nodes.length){
    el.innerHTML = '<div class="empty">' + (lang === 'fa' ? 'هیچ نودی یافت نشد' : 'No nodes found') + '</div>';
    return;
  }
  
  el.innerHTML = nodes.map(n => {
    const isEmpty = !n.address;
    const statusColor = {
      'online': 'var(--green)',
      'offline': 'var(--red)',
      'error': 'var(--red)',
      'empty': 'var(--text3)',
      'unknown': 'var(--yellow)',
    }[n.status] || 'var(--text3)';
    
    const statusIcon = {
      'online': '🟢',
      'offline': '🔴',
      'error': '⚠️',
      'empty': '⚪',
      'unknown': '🟡',
    }[n.status] || '⚪';
    
    const statusText = {
      'online': lang === 'fa' ? 'آنلاین' : 'Online',
      'offline': lang === 'fa' ? 'آفلاین' : 'Offline',
      'error': lang === 'fa' ? 'خطا' : 'Error',
      'empty': lang === 'fa' ? 'خالی' : 'Empty',
      'unknown': lang === 'fa' ? 'نامشخص' : 'Unknown',
    }[n.status] || 'Unknown';
    
    if(isEmpty){
      // کارت خالی
      return `
        <div class="card" style="margin:0;padding:16px;border:1px dashed var(--border)">
          <div style="display:flex;align-items:center;gap:14px;flex-wrap:wrap">
            <div style="font-size:24px;font-weight:800;color:var(--text3);width:36px;text-align:center">${n.slot}</div>
            <div style="font-size:28px">${n.flag}</div>
            <div style="flex:1;min-width:120px">
              <div style="font-weight:700;font-size:14px">${esc(n.name)}</div>
              <div style="font-size:11px;color:var(--text3);margin-top:2px">${lang === 'fa' ? 'اسلات خالی' : 'Empty slot'}</div>
            </div>
            <button class="btn btn-gold" onclick="showAddNodeMo(${n.slot})">
              ➕ ${lang === 'fa' ? 'افزودن نود' : 'Add Node'}
            </button>
          </div>
        </div>
      `;
    }
    
    // کارت پر
    return `
      <div class="card" style="margin:0;padding:16px;border:1px solid var(--border2)">
        <div style="display:flex;align-items:center;gap:14px;flex-wrap:wrap;margin-bottom:12px">
          <div style="font-size:24px;font-weight:800;color:var(--text3);width:36px;text-align:center">${n.slot}</div>
          <div style="font-size:28px">${n.flag}</div>
          <div style="flex:1;min-width:140px">
            <div style="font-weight:700;font-size:14px">${esc(n.name)}</div>
            <div style="font-size:11px;color:var(--text3);margin-top:2px;font-family:monospace;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;direction:ltr;text-align:left">${esc(n.address)}</div>
          </div>
          <div style="display:flex;align-items:center;gap:6px;padding:6px 12px;border-radius:20px;background:${statusColor}22;border:1px solid ${statusColor}66">
            <span style="font-size:14px">${statusIcon}</span>
            <span style="font-size:12px;font-weight:700;color:${statusColor}">${statusText}</span>
          </div>
        </div>
        <div style="display:flex;gap:6px;flex-wrap:wrap">
          <button class="act-btn act-edit" onclick="showAddNodeMo(${n.slot}, true)">✏️ ${tr('edit')}</button>
          <button class="act-btn act-copy" onclick="testNode(${n.slot})">🔍 ${lang === 'fa' ? 'تست' : 'Test'}</button>
          <button class="act-btn act-del" onclick="removeNode(${n.slot})">🗑️ ${tr('del')}</button>
        </div>
      </div>
    `;
  }).join('');
}

async function showAddNodeMo(slot, isEdit){
  // لود کردن اطلاعات اسلات
  try{
    const r = await fetch('/api/nodes');
    if(!r.ok) throw new Error('Failed to load');
    const d = await r.json();
    const node = (d.nodes || []).find(n => n.slot === slot);
    if(!node) throw new Error('Slot not found');
    
    // تنظیم مودال
    $m('node-slot').value = slot;
    $m('mo-node-title').textContent = isEdit 
      ? (lang === 'fa' ? `ویرایش نود اسلات ${slot}` : `Edit node slot ${slot}`)
      : (lang === 'fa' ? `افزودن نود به اسلات ${slot}` : `Add node to slot ${slot}`);
    
    // نمایش اطلاعات اسلات
    $m('node-slot-info').innerHTML = `
      <div style="font-size:32px;margin-bottom:4px">${node.flag}</div>
      <div style="font-weight:700">${esc(node.name)}</div>
      <div style="font-size:11px;color:var(--text3);margin-top:2px">${lang === 'fa' ? 'اسلات' : 'Slot'} #${slot}</div>
    `;
    
    // پر کردن فیلدها
    $m('node-name').value = node.address ? node.name : '';
    $m('node-address').value = node.address || '';
    $m('node-token').value = '';
    
    // مخفی کردن نتیجه تست
    $m('node-test-result').style.display = 'none';
    
    // نمایش مودال
    $m('mo-node').classList.add('show');
  }catch(e){
    toast(e.message || 'Error', true);
  }
}

async function saveNode(){
  const slot = parseInt($m('node-slot').value);
  const name = $m('node-name').value.trim();
  const address = $m('node-address').value.trim();
  const token = $m('node-token').value.trim();
  
  if(!name){
    toast(lang === 'fa' ? 'نام نود الزامی است' : 'Node name is required', true);
    return;
  }
  if(!address){
    toast(lang === 'fa' ? 'آدرس پنل الزامی است' : 'Panel address is required', true);
    return;
  }
  if(!token){
    toast(lang === 'fa' ? 'توکن API الزامی است' : 'API token is required', true);
    return;
  }
  
  $m('node-save-btn').disabled = true;
  $m('node-save-btn').textContent = lang === 'fa' ? 'در حال ذخیره...' : 'Saving...';
  
  try{
    const r = await fetch('/api/nodes', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        slot: slot,
        name: name,
        address: address,
        api_token: token,
      })
    });
    
    if(!r.ok){
      const err = await r.json().catch(() => ({}));
      throw new Error(err.detail || 'Error');
    }
    
    const d = await r.json();
    
    // نمایش نتیجه تست
    const test = d.test || {};
    const resultEl = $m('node-test-result');
    resultEl.style.display = '';
    
    if(test.ok){
      resultEl.style.background = 'var(--green-dim)';
      resultEl.style.color = 'var(--green)';
      resultEl.style.border = '1px solid rgba(74,222,128,0.3)';
      resultEl.textContent = `✅ ${lang === 'fa' ? 'اتصال موفق!' : 'Connected!'}`;
    }else{
      resultEl.style.background = 'var(--red-dim)';
      resultEl.style.color = 'var(--red)';
      resultEl.style.border = '1px solid rgba(248,113,113,0.3)';
      resultEl.textContent = `❌ ${test.message || (lang === 'fa' ? 'اتصال ناموفق' : 'Connection failed')}`;
    }
    
    // آپدیت لیست
    await loadNodes();
    
    // بستن مودال بعد از ۱ ثانیه
    setTimeout(() => {
      $m('mo-node').classList.remove('show');
    }, 1200);
    
    if(test.ok){
      toast(lang === 'fa' ? '✅ نود با موفقیت اضافه شد' : '✅ Node added successfully');
    }else{
      toast(lang === 'fa' ? '⚠️ نود ذخیره شد ولی اتصال برقرار نشد' : '⚠️ Node saved but connection failed', true);
    }
    
  }catch(e){
    toast(e.message || 'Error', true);
  }finally{
    $m('node-save-btn').disabled = false;
    $m('node-save-btn').textContent = lang === 'fa' ? 'ذخیره' : 'Save';
  }
}

async function testNode(slot){
  try{
    toast(lang === 'fa' ? 'در حال تست...' : 'Testing...');
    const r = await fetch(`/api/nodes/${slot}/test`, {method: 'POST'});
    if(!r.ok) throw new Error('Test failed');
    const d = await r.json();
    
    if(d.ok){
      toast(`✅ ${d.message || 'OK'}`);
    }else{
      toast(`❌ ${d.message || 'Failed'}`, true);
    }
    
    // آپدیت لیست
    await loadNodes();
  }catch(e){
    toast(e.message || 'Error', true);
  }
}

async function testAllNodes(){
  try{
    toast(lang === 'fa' ? 'در حال تست همه نودها...' : 'Testing all nodes...');
    const r = await fetch('/api/nodes/test-all', {method: 'POST'});
    if(!r.ok) throw new Error('Test failed');
    const d = await r.json();
    
    const online = (d.results || []).filter(x => x.ok).length;
    const total = (d.results || []).length;
    
    toast(`✅ ${online}/${total} ${lang === 'fa' ? 'نود آنلاین' : 'nodes online'}`);
    await loadNodes();
  }catch(e){
    toast(e.message || 'Error', true);
  }
}

async function removeNode(slot){
  if(!confirm(lang === 'fa' ? 'حذف این نود؟' : 'Remove this node?')) return;
  
  try{
    const r = await fetch(`/api/nodes/${slot}`, {method: 'DELETE'});
    if(!r.ok) throw new Error('Delete failed');
    toast(lang === 'fa' ? '✅ نود حذف شد' : '✅ Node removed');
    await loadNodes();
  }catch(e){
    toast(e.message || 'Error', true);
  }
}

// وقتی کاربر روی صفحه Nodes کلیک می‌کنه
const originalSwitchPage = switchPage;
switchPage = function(id){
  originalSwitchPage(id);
  if(id === 'nodes'){
    loadNodes();
  }
};

// ── Panel Role & Node Settings ─────────────────────────────────────────
let panelCountries = [];

async function loadPanelRole(){
  try{
    const r = await fetch('/api/panel/role');
    if(!r.ok) return;
    const d = await r.json();
    
    if(d.panel_role === 'slave'){
      $m('prole-slave').checked = true;
    }else{
      $m('prole-master').checked = true;
    }
    
    $m('prole-name').value = d.panel_name || '';
    
    await loadCountriesList();
    $m('prole-country').value = d.panel_country || 'nl';
    
    $m('prole-token').value = d.my_api_token || '';
    
    // ⭐ فیلدهای Master
    if($m('prole-slot')) $m('prole-slot').value = d.panel_slot || 1;
    if($m('prole-master-url')) $m('prole-master-url').value = d.master_url || '';
    if($m('prole-master-token')) $m('prole-master-token').value = d.master_token || '';
    
    toggleTokenSection(d.panel_role);
    
    $m('prole-status').textContent = d.panel_role === 'master' ? '🔑 Master' : '🖥️ Node';
    $m('prole-status').style.color = d.panel_role === 'master' ? 'var(--gold)' : 'var(--green)';
    
  }catch(e){
    console.error('Error loading panel role:', e);
  }
}

async function loadCountriesList(){
  if(panelCountries.length > 0) return;
  try{
    const r = await fetch('/api/countries');
    if(!r.ok) return;
    const d = await r.json();
    panelCountries = d.countries || [];
    
    const sel = $m('prole-country');
    sel.innerHTML = panelCountries.map(c => 
      `<option value="${c.code}">${c.flag} ${c.name}</option>`
    ).join('');
  }catch(e){
    console.error('Error loading countries:', e);
  }
}

function toggleTokenSection(role){
  const tokenSection = $m('prole-token-section');
  const masterSection = $m('prole-master-section');
  if(!tokenSection) return;
  if(role === 'slave'){
    tokenSection.style.display = '';
    if(masterSection) masterSection.style.display = '';
  }else{
    tokenSection.style.display = 'none';
    if(masterSection) masterSection.style.display = 'none';
  }
}

document.addEventListener('change', function(e){
  if(e.target.name === 'panel_role'){
    toggleTokenSection(e.target.value);
  }
});

async function savePanelRole(){
  const role = document.querySelector('input[name="panel_role"]:checked')?.value || 'master';
  const name = $m('prole-name').value.trim();
  const country = $m('prole-country').value;
  const slot = parseInt($m('prole-slot')?.value || '1');
  const masterUrl = ($m('prole-master-url')?.value || '').trim();
  const masterToken = ($m('prole-master-token')?.value || '').trim();
  
  if(!name){
    toast('نام پنل الزامی است', true);
    return;
  }
  if(!country){
    toast('کشور را انتخاب کنید', true);
    return;
  }
  
  $m('prole-save-btn').disabled = true;
  
  try{
    const r = await fetch('/api/panel/role', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        panel_role: role,
        panel_name: name,
        panel_country: country,
        panel_slot: slot,
        master_url: masterUrl,
        master_token: masterToken,
      })
    });
    
    if(!r.ok){
      const err = await r.json().catch(() => ({}));
      throw new Error(err.detail || 'Error');
    }
    
    const d = await r.json();
    toast(`✅ ذخیره شد: ${d.panel_flag} ${d.panel_name} (${role})`);
    
    $m('prole-status').textContent = role === 'master' ? '🔑 Master' : '🖥️ Node';
    $m('prole-status').style.color = role === 'master' ? 'var(--gold)' : 'var(--green)';
    
  }catch(e){
    toast(e.message || 'خطا در ذخیره', true);
  }finally{
    $m('prole-save-btn').disabled = false;
  }
}

function copyPanelToken(){
  const tok = $m('prole-token').value;
  if(!tok){
    toast('توکن موجود نیست', true);
    return;
  }
  navigator.clipboard.writeText(tok).then(() => {
    toast('✅ توکن کپی شد!');
  }).catch(() => {
    const ta = document.createElement('textarea');
    ta.value = tok;
    ta.style.position = 'fixed';
    ta.style.left = '-9999px';
    document.body.appendChild(ta);
    ta.select();
    document.execCommand('copy');
    document.body.removeChild(ta);
    toast('✅ توکن کپی شد!');
  });
}

async function regeneratePanelToken(){
  if(!confirm('⚠️ توکن فعلی بی‌اعتبار می‌شه!\n\nاگه این پنل نود هست و مستر بهش وصله، باید توکن جدید رو توی مستر وارد کنی.\n\nادامه؟')) return;
  
  try{
    const r = await fetch('/api/panel/regenerate-token', {method: 'POST'});
    if(!r.ok) throw new Error('Error');
    const d = await r.json();
    
    $m('prole-token').value = d.my_api_token;
    toast('✅ توکن جدید تولید شد!');
    
  }catch(e){
    toast('خطا در تولید توکن', true);
  }
}

// ── Railway / Permanent Database ──────────────────────────────────────────

async function fetchRailwayProjects(){
  const token=$m('rw-token').value.trim();
  if(!token){toast('Enter your Railway token first',true);return}
  const btn=$m('rw-fetch-btn');
  const sel=$m('rw-project');
  btn.disabled=true;btn.textContent='Loading...';
  sel.disabled=true;sel.innerHTML='<option>Loading...</option>';
  $m('rw-volume-info').style.display='none';
  try{
    const r=await fetch('/api/railway/projects',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token})});
    if(!r.ok)throw new Error((await r.json()).detail||'Error');
    const d=await r.json();
    sel.innerHTML='<option value="">-- Select a project --</option>'+d.projects.map(p=>`<option value="${p.id}">${esc(p.name)}</option>`).join('');
    sel.disabled=false;
    toast('Found '+d.projects.length+' project(s)');
  }catch(e){toast(e.message||'Failed to fetch projects',true);sel.innerHTML='<option value="">Error loading</option>'}
  finally{btn.disabled=false;btn.textContent=btn.getAttribute('data-'+lang)||'Fetch'}
}

async function checkRailwayVolume(){
  const token=$m('rw-token').value.trim();
  const pid=$m('rw-project').value;
  if(!token||!pid){toast('Select a project first',true);return}
  const info=$m('rw-volume-info');
  const icon=$m('rw-volume-icon');
  const title=$m('rw-volume-title');
  const desc=$m('rw-volume-desc');
  const cbtn=$m('rw-create-btn');
  info.style.display='';icon.textContent='⏳';title.textContent='Checking...';desc.textContent='';cbtn.style.display='none';
  try{
    const r=await fetch('/api/railway/volume-status',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token,project_id:pid})});
    if(!r.ok)throw new Error((await r.json()).detail||'Error');
    const d=await r.json();
    const hasData=d.has_data_volume;
    if(hasData){
      icon.textContent='✅';icon.style.color='var(--green)';
      title.textContent='Volume at /data exists!';
      const v=d.volumes.find(x=>x.path==='data'||x.path==='/data')||d.volumes[0];
      desc.textContent=(v?'ID: '+v.id+' | Name: '+v.name+' | State: '+v.state:'');
      cbtn.style.display='none';
      $m('rdb-status').textContent='✅ Active';$m('rdb-status').style.color='var(--green)';
    }else{
      // No volume found - create it automatically, no manual click needed.
      icon.textContent='⏳';title.textContent='No volume found, creating one automatically...';desc.textContent='';
      $m('rdb-status').textContent='⏳ Creating...';$m('rdb-status').style.color='var(--gold)';
      await createRailwayVolume(true);
    }
  }catch(e){toast(e.message||'Failed to check',true);info.style.display='none'}
}

async function createRailwayVolume(silent){
  const token=$m('rw-token').value.trim();
  const pid=$m('rw-project').value;
  if(!token||!pid){toast('Select a project first',true);return}
  const icon=$m('rw-volume-icon');
  const title=$m('rw-volume-title');
  const desc=$m('rw-volume-desc');
  const cbtn=$m('rw-create-btn');
  cbtn.disabled=true;cbtn.textContent='Creating...';
  try{
    const r=await fetch('/api/railway/create-volume',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token,project_id:pid})});
    if(!r.ok)throw new Error((await r.json()).detail||'Error');
    if(!silent)toast('Volume created successfully!');
    else toast('/data volume created automatically');
    icon.textContent='✅';icon.style.color='var(--green)';
    title.textContent='Volume at /data created!';
    desc.textContent='It may take a few seconds to finish provisioning.';
    cbtn.style.display='none';
    $m('rdb-status').textContent='✅ Active';$m('rdb-status').style.color='var(--green)';
  }catch(e){
    icon.textContent='❌';icon.style.color='var(--red)';
    title.textContent='No volume at /data found';
    desc.textContent=e.message||'Failed to auto-create volume. Click below to retry.';
    cbtn.style.display='';
    $m('rdb-status').textContent='❌ Missing';$m('rdb-status').style.color='var(--red)';
    toast(e.message||'Failed to create volume',true);
  }
  finally{cbtn.disabled=false;cbtn.textContent=cbtn.getAttribute('data-'+lang)||'Create Volume'}
}

// Auto-check volume when project selection changes
document.addEventListener('change',function(e){
  if(e.target.id==='rw-project'&&e.target.value){
    checkRailwayVolume();
  }
});

// A lightweight refresh for rings only. A failed read is never displayed as 0%.
let krMeterTimer, krMeterExpiry, krMeterFetch, krMeterSample=null;
function krMetersVisible(){return isAuthenticated&&!document.hidden&&$m('page-dashboard').classList.contains('active')}
function krShowMeters(data){
  const trm=(fa,en)=>lang==='fa'?fa:en;
  const scope=s=>s==='cgroup'?trm('کانتینر','Container'):trm('میزبان پنل','Panel host');
  for(const id of ['cpu','mem']){
    const isCPU=id==='cpu',value=isCPU?data?.cpu_percent:data?.memory_percent;
    const valid=Number.isFinite(value)&&value>=0&&value<=100;
    const number=$m(id+'-v'),arc=$m(id+'-circle'),box=arc.closest('.circle-stat');
    const color=!valid?'var(--text3)':value>80?'#f87171':isCPU?(value>50?'#fbbf24':'#4ade80'):(value>50?'#f59e0b':'#fbbf24');
    const text=valid?value.toFixed(1).replace(/\.0$/,'')+'%':'—';
    number.textContent=text;number.style.color=arc.style.color=arc.style.stroke=color;
    arc.style.opacity=valid&&value>0?'1':'0';
    arc.style.strokeDashoffset=String(100-(valid?value:0));
    const name=isCPU?'CPU':'RAM';
    let desc=trm('هنوز دادهٔ تازه‌ای در دسترس نیست','No fresh reading yet');
    if(valid){
      desc=scope(isCPU?data.cpu_scope:data.memory_scope);
      if(isCPU)desc+=` · ${data.cpu_cores} vCPU · ${trm('میانگین','Average')} ${data.cpu_seconds} s`;
      else desc+=` · ${krSize(data.memory_used)} / ${krSize(data.memory_total)} · `+(data.memory_scope==='cgroup'?trm('شامل کش','Includes cache'):trm('کل منهای حافظهٔ در دسترس','Total minus available'));
    }
    box.setAttribute('aria-label',name+' '+text+' · '+desc);
    box.querySelector('.kr-reading').textContent=desc;
  }
}
function krMetersStop(){
  clearInterval(krMeterTimer);clearTimeout(krMeterExpiry);krMeterTimer=null;
  krMeterFetch?.abort();krMeterFetch=null;krMeterSample=null;krShowMeters(null);
}
async function krMeterPoll(){
  if(!krMetersVisible()||krMeterFetch)return;
  const ctrl=new AbortController();krMeterFetch=ctrl;
  const started=performance.now(),timer=setTimeout(()=>ctrl.abort(),4200);
  try{
    const r=await fetch('/api/dashboard/resources',{cache:'no-store',signal:ctrl.signal});
    if(krMeterFetch!==ctrl)return;
    if(r.status===401){showLogin();return}
    if(!r.ok)throw Error();
    const fresh=await r.json();
    if(krMeterFetch!==ctrl||!krMetersVisible())return;
    if(!Number.isFinite(fresh.sample_age)||fresh.sample_age+(performance.now()-started)/1000>6)throw Error();
    clearTimeout(krMeterExpiry);krMeterSample=fresh;krShowMeters(fresh);
    krMeterExpiry=setTimeout(()=>{krMeterSample=null;krShowMeters(null)},6000-1000*fresh.sample_age-(performance.now()-started));
  }catch(e){if(krMeterFetch===ctrl){krMeterSample=null;krShowMeters(null)}}
  finally{clearTimeout(timer);if(krMeterFetch===ctrl)krMeterFetch=null}
}
function krMetersSync(){
  krMetersStop();
  if(krMetersVisible()){krMeterPoll();krMeterTimer=setInterval(krMeterPoll,2000)}
}
document.addEventListener('visibilitychange',krMetersSync);
window.addEventListener('pagehide',krMetersStop);
window.addEventListener('pageshow',e=>{if(e.persisted)krMetersSync()});
window.addEventListener('offline',krMetersStop);
window.addEventListener('online',krMetersSync);

async function activityFetch(url){
  const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),8500);
  try{return await fetch(url,{cache:'no-store',signal:controller.signal})}
  finally{clearTimeout(timeout)}
}
async function loadStats(){
  const request=++krRequest;
  try{
    const r=await activityFetch('/stats?window_hours='+krHours);
    if(r.status===401){showLogin();return}
    if(!r.ok)throw Error();
    const result=await r.json();if(request!==krRequest)return;
    sData=result;
    const svLinks=$m('sv-links');if(svLinks)svLinks.textContent=sData.links_count||0;
    const svUp=$m('sv-uptime');if(svUp)svUp.textContent=sData.uptime||'-';
    const svOnline=$m('sv-online');if(svOnline)svOnline.textContent=sData.online_users??'—';
    const nb=$m('nb');if(nb)nb.textContent=sData.links_count||0;
    
// ═══════════════════════════════════════════════════════════
    if($m('t-tr'))$m('t-tr').textContent=krSize((sData.total_traffic_mb||0)*1048576);
    if($m('t-rq'))$m('t-rq').textContent=(sData.total_requests||0).toLocaleString();

    updChart();
  }catch(e){if(request===krRequest){
    const online=$m('sv-online');if(online)online.textContent='—';
    krMessage(krText('به‌روزرسانی آمار انجام نشد','Stats unavailable'))
  }}
}

let kiLoadId=0;
async function loadLinks(){
  const ticket=++kiLoadId;
  try{
    const r=await activityFetch('/api/links');
    if(r.status===401){showLogin();return}
    if(!r.ok)throw new Error();
    const d=await r.json();
    if(ticket!==kiLoadId)return;
    allLinks=d.links||[];userAnalytics.update(true);filterLinks();
  }catch(e){if(ticket===kiLoadId){
    for(const l of allLinks)l.active_ips=null;userAnalytics.update(false);
    filterLinks();
  }}
}

async function chgPw(){
  const cur=$m('cpw').value;const nw=$m('npw').value;
  if(!cur||!nw){toast('Fill all fields',true);return}
  if(nw.length<4){toast('Password must be at least 4 characters',true);return}
  try{
    const r=await fetch('/api/change-password',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({current_password:cur,new_password:nw})});
    if(!r.ok){const d=await r.json().catch(()=>({}));throw new Error(d.detail||'Error')}
    toast('Password updated');$m('cpw').value='';$m('npw').value='';
  }catch(e){toast(e.message,true)}
}

let krHours=24, krRequest=0;
const krText=(fa,en)=>lang==='fa'?fa:en;
function krSize(n, precision=2){
  if(!Number.isFinite(n))return '–';
  const i=Math.min(5,Math.floor(Math.log(Math.max(1,n))/Math.log(1024)));
  return Number((n/1024**i).toFixed(i?precision:0))+' '+['B','KB','MB','GB','TB','PB'][i];
}
function krMessage(text){
  $m('kr-empty').hidden=!text;$m('kr-empty').firstElementChild.textContent=text||'';
}
document.querySelectorAll('.kr-tabs button').forEach(b=>b.addEventListener('click',()=>{
  krHours=Number(b.dataset.hours);
  document.querySelectorAll('.kr-tabs button').forEach(k=>k.setAttribute('aria-pressed',String(k===b)));
  if(tChart){tChart.data.labels=[];tChart.data.datasets.forEach(d=>d.data=[]);tChart.tooltip?.setActiveElements([], {x:0,y:0});tChart.update('none')}
  krMessage('…');loadStats();
}));
function krTime(minute,withDay){
  const date=new Date((minute+210)*60000), two=n=>String(n).padStart(2,'0');
  const time=two(date.getUTCHours())+':'+two(date.getUTCMinutes());
  return withDay?two(date.getUTCMonth()+1)+'/'+two(date.getUTCDate())+' '+time:time;
}
function krDataset(borderColor){
  return {borderColor,data:[],fill:true,cubicInterpolationMode:'monotone',pointRadius:0,pointHoverRadius:4,
    pointHoverBorderWidth:2,borderWidth:2.2,backgroundColor:({chart, dataset})=>{
      const area=chart.chartArea;if(!area)return 'transparent';
      const grad=chart.ctx.createLinearGradient(0,area.top,0,area.bottom);
      grad.addColorStop(0,dataset.borderColor+'4d');grad.addColorStop(.6,dataset.borderColor+'15');grad.addColorStop(1,dataset.borderColor+'00');return grad;
    }};
}
function initChart(){
  const ctx=$m('tc');if(!ctx||tChart||typeof Chart==='undefined')return;
  tChart=new Chart(ctx,{
    type:'line',data:{labels:[],datasets:[krDataset('#28e5ac'),krDataset('#ba8bff')]},
    options:{responsive:true,maintainAspectRatio:false,animation:false,interaction:{mode:'index',intersect:false},
      plugins:{legend:{display:false},tooltip:{padding:12,cornerRadius:10,boxWidth:8,boxHeight:8,bodySpacing:6,
        bodyFont:{family:'Vazirmatn, sans-serif',size:12},callbacks:{
          title:items=>{const w=sData.dashboard;if(!items.length||!w||w.hours!==krHours)return '';
            const a=w.start+items[0].dataIndex*w.step;
            return krTime(a,true)+' – '+krTime(a+w.step,false)+'  (Tehran)'},
          label:p=>` ${p.dataset.label}: ${krSize(p.raw,3)} · ${p.raw.toLocaleString('en-US')} B`
        }}},
      scales:{x:{grid:{display:false},ticks:{maxRotation:0,autoSkip:true,maxTicksLimit:8,font:{size:10}}},
        y:{beginAtZero:true,grid:{color:'#88889b20'},border:{display:false},ticks:{maxTicksLimit:6,font:{size:10},callback:v=>krSize(v,1)}}}
    }
  });
  updChartColors();
}

function updChartColors(){
  if(!tChart)return;
  const light=theme==='light',shade=light?'#565e73':'#a4a4b5';
  tChart.data.datasets.forEach((d,i)=>{
    d.borderColor=d.pointBackgroundColor=i?(light?'#7740c6':'#ba8bff'):(light?'#008462':'#28e5ac');
  });
  tChart.options.scales.x.ticks.color=tChart.options.scales.y.ticks.color=shade;
  tChart.options.scales.y.grid.color=light?'#4646701c':'#b3b2c516';
  tChart.options.plugins.tooltip.rtl=lang==='fa';
  tChart.update('none');
}
function updChart(){
  const w=sData.dashboard;if(!w||w.hours!==krHours)return;
  $m('kr-today').textContent=krSize(w.today);
  if(!tChart){krMessage(krText('نمودار بارگذاری نشد','Chart unavailable'));return}
  const empty=!w.points.some(([d,u])=>d||u);
  krMessage(empty?krText('در این بازه ترافیکی ثبت نشده','No traffic recorded in this period'):'');
  const names=[krText('دانلود','Download'),krText('آپلود','Upload')];
  tChart.data.labels=w.points.map((_,i)=>krTime(w.start+i*w.step,krHours===168));
  tChart.data.datasets.forEach((d,i)=>{d.label=names[i];d.data=w.points.map(row=>row[i])});
  tChart.options.scales.x.ticks.maxTicksLimit=innerWidth<640?(krHours===168?3:5):(krHours===168?7:10);
  tChart.options.scales.y.suggestedMax=empty?1048576:undefined;
  tChart.update('none');
}

async function loadAddrs(){
  try{
    const r=await fetch('/api/addresses');
    if(!r.ok)throw new Error();
    const d=await r.json();allAddrs=d.addresses||[];renderAddrs();
  }catch(e){}
}

function renderAddrs(){
  const el=$m('addr-list');
  if(!el)return;
  if(!allAddrs||!allAddrs.length){el.innerHTML='<div style="color:var(--text3);font-size:12px">No addresses added</div>';return}
  el.innerHTML=allAddrs.map((a,i)=>`<div style="display:flex;align-items:center;justify-content:space-between;padding:12px 14px;background:var(--surface3);border:1px solid var(--border);border-radius:10px;margin-bottom:8px">
    <div style="display:flex;align-items:center;gap:10px">
      <span style="color:var(--gold);font-size:16px">🌐</span>
      <div><div style="font-size:14px;font-weight:600">${esc(a)}</div><div style="font-size:11px;color:var(--text3);margin-top:2px">Address #${i+1}</div></div>
    </div>
    <button class="act-btn act-del" onclick="delAddr(${i})">${tr('del')}</button>
  </div>`).join('');
}

function showAddAddrMo(){$m('na').value='';$m('mo-addr').classList.add('show')}

// ── Notifications ────────────────────────────────────────────────────────
const NOTIF_ICONS = {update:'🔔',quota:'⚠️',expiry:'⏰',info:'ℹ️'};

async function loadNotifs(){
  try{
    const r=await fetch('/api/notifications');
    if(r.status===401)return;
    if(!r.ok)return;
    const d=await r.json();
    renderNotifs(d.notifications||[]);
  }catch(e){}
}

function renderNotifs(notifs){
  const el=$m('notif-list');
  if(!el)return;
  if(!notifs||!notifs.length){
    el.innerHTML='<div class="empty" style="padding:32px">'+(lang==='fa'?'هیچ اعلانی وجود ندارد':'No notifications')+'</div>';
    return;
  }
  el.innerHTML=notifs.map(n=>{
    const icon=NOTIF_ICONS[n.type]||'ℹ️';
    const cls=n.seen?'':'unseen';
    const time=new Date(n.created_at).toLocaleString();
    const linkHtml=n.link?`<a href="${esc(n.link)}" target="_blank" class="notif-link">${tr('gh')} ↗</a>`:'';
    return `<div class="notif-item ${cls}" onclick="markSeen(${n.id})">
      <div class="notif-icon ${n.type}">${icon}</div>
      <div class="notif-body">
        <div class="notif-title">${esc(n.title)}</div>
        <div class="notif-msg">${esc(n.message)}</div>
        <div class="notif-time">${time}</div>
        ${linkHtml}
      </div>
      ${n.seen?'':'<div class="notif-dot"></div>'}
    </div>`;
  }).join('');
}

async function markSeen(id){
  await fetch('/api/notifications/'+id+'/seen',{method:'POST'});
  await loadNotifs();
  await updateNotifBadge();
}

async function markAllSeen(){
  await fetch('/api/notifications/seen-all',{method:'POST'});
  await loadNotifs();
  await updateNotifBadge();
}

async function clearNotifs(){
  if(!confirm(lang==='fa'?'حذف همه اعلانات؟':'Clear all notifications?'))return;
  await fetch('/api/notifications',{method:'DELETE'});
  await loadNotifs();
  await updateNotifBadge();
}

async function updateNotifBadge(){
  try{
    const r=await fetch('/api/notifications/count');
    if(!r.ok)return;
    const d=await r.json();
    const badge=$m('notif-badge');
    if(badge){
      if(d.count>0){badge.style.display='';badge.textContent=d.count}
      else{badge.style.display='none'}
    }
  }catch(e){}
}

async function addAddrs(){
  const lines=($m('na').value||'').trim().split('\n').map(l=>l.trim()).filter(l=>l);
  let ok=0,fail=0;
  for(const a of lines){
    if(!/^[a-zA-Z0-9\-_. ]+$/.test(a)){fail++;continue}
    try{
      const r=await fetch('/api/addresses',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({address:a})});
      if(r.ok)ok++;else fail++;
    }catch(e){fail++}
  }
  if(ok)toast('Added '+ok);
  if(fail)toast(fail+' failed',true);
  if(ok){$m('mo-addr').classList.remove('show');await loadAddrs()}
}

async function delAddr(i){
  if(!confirm('Delete this address?'))return;
  try{
    const r=await fetch('/api/addresses/'+i,{method:'DELETE'});
    if(!r.ok)throw new Error();
    toast('Deleted');await loadAddrs();
  }catch(e){toast('Error deleting',true)}
}

async function delAllAddrs(){
  if(!allAddrs||!allAddrs.length){toast('No addresses to delete',true);return}
  if(!confirm('Delete ALL clean IP addresses?'))return;
  try{
    const r=await fetch('/api/addresses',{method:'DELETE'});
    if(!r.ok)throw new Error();
    toast('All addresses deleted');await loadAddrs();
  }catch(e){toast('Error deleting',true)}
}

// همه‌ی آی‌پی‌های railway_ips.txt رو یکجا (یک درخواست، بدون تاخیر
// به‌ازای هر آی‌پی) به لیست Clean IP اضافه می‌کنه.
async function importAddrs(source){
  try{
    const r=await fetch('/api/addresses/import/'+source,{method:'POST'});
    const d=await r.json().catch(()=>null);
    if(!r.ok){toast((d&&d.detail)||'Error importing',true);return}
    toast((d.added||0)+' address(es) added, '+((d.total_in_file||0)-(d.added||0))+' already existed');
    await loadAddrs();
  }catch(e){toast('Error importing',true)}
}

// Stars for login page
(function generateLoginStars(){
  const c = document.getElementById('login-stars');
  if(!c) return;
  const N = 40;
  let html = '';
  for(let i = 0; i < N; i++){
    const size = (Math.random() * 2 + 1).toFixed(1);
    const top = (Math.random() * 100).toFixed(2);
    const left = (Math.random() * 100).toFixed(2);
    const dur = (Math.random() * 3 + 2).toFixed(2);
    const delay = (Math.random() * 4).toFixed(2);
    html += `<span class="ls" style="--spark:${Number(top)<50?'118,248,201':'209,165,255'};width:${size}px;height:${size}px;top:${top}%;left:${left}%;animation-duration:${dur}s;animation-delay:${delay}s"></span>`;
  }
  c.innerHTML = html;
})();


// Panel stars
(function generatePanelStars(){
  const c = document.getElementById('panel-stars');
  if(!c) return;
  const N = 35;
  let html = '';
  for(let i = 0; i < N; i++){
    const size = (Math.random() * 2 + 1).toFixed(1);
    const top = (Math.random() * 100).toFixed(2);
    const left = (Math.random() * 100).toFixed(2);
    const dur = (Math.random() * 3 + 2.5).toFixed(2);
    const delay = (Math.random() * 5).toFixed(2);
    html += `<span class="ps" style="width:${size}px;height:${size}px;top:${top}%;left:${left}%;animation-duration:${dur}s;animation-delay:${delay}s"></span>`;
  }
  c.innerHTML = html;
})();


setTheme(theme);
setLang('fa');
checkAuth();
let statsInterval=null;
function startPolling(){
  if(statsInterval)clearInterval(statsInterval);
  statsInterval=setInterval(()=>{if(isAuthenticated){loadStats();loadLinks();updateNotifBadge()}},12000);
}
startPolling();
function refreshPresence(){if(isAuthenticated&&!document.hidden){loadStats();loadLinks()}}
document.addEventListener('visibilitychange',refreshPresence);
window.addEventListener('online',refreshPresence);
window.addEventListener('offline',()=>{
  if(!isAuthenticated)return;
  ++krRequest;++kiLoadId;
  const el=$m('sv-online');if(el)el.textContent='—';
  allLinks.forEach(l=>l.active_ips=null);userAnalytics.update(false);filterLinks();
});

// ── Panel update notifications (checks GitHub for new releases) ────────
const PANEL_VERSION_KEY='mmd_panel_last_version';
const PANEL_GH_NOTIFIED_KEY='mmd_panel_last_notified_gh';
let loadedPanelVersion=null;

async function checkPanelVersion(isPeriodic){
  try{
    const r=await fetch('/api/version');
    if(!r.ok)return;
    const d=await r.json();
    const serverVersion=d.version;

    // Detect that this panel instance was updated since the last time we visited
    if(!loadedPanelVersion){
      loadedPanelVersion=serverVersion;
      const lastSeen=localStorage.getItem(PANEL_VERSION_KEY);
      if(lastSeen&&lastSeen!==serverVersion){
        toast('✅ پنل با موفقیت به نسخه‌ی v'+serverVersion+' آپدیت شد');
      }
      localStorage.setItem(PANEL_VERSION_KEY,serverVersion);
    }

    // Detect that GitHub has a newer release than what's currently running
    if(d.update_available&&d.latest_github_version){
      const alreadyNotified=localStorage.getItem(PANEL_GH_NOTIFIED_KEY);
      if(alreadyNotified!==d.latest_github_version){
        toast('🚀 New version available on GitHub: '+d.latest_github_version+' - pull the latest update');
        localStorage.setItem(PANEL_GH_NOTIFIED_KEY,d.latest_github_version);
      }
    }
  }catch(e){}
}
checkPanelVersion(false);
setInterval(()=>checkPanelVersion(true),5*60*1000);
</script>
</body>
</html>"""

@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    return HTMLResponse(content=PANEL_HTML)

@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard_page(request: Request):
    return HTMLResponse(content=PANEL_HTML)

@app.get("/kdb", response_class=HTMLResponse)
async def panel_page(request: Request):
    return HTMLResponse(content=PANEL_HTML)

# ═══════════════════════════════════════════════════════════════════════
# 🌐 NODE API — مدیریت نودها (روی مستر)
# ═══════════════════════════════════════════════════════════════════════

# Karasu 06: manual backfill. Subscriptions already read live node configs by UUID.
from copy import deepcopy
from weakref import WeakValueDictionary

_ki_writes = WeakValueDictionary()
_ki_job = None
_ki_state = {'status': 'idle'}


def _ki_lock(uid):
    # Serialize outbound edits/deletes and backfill for this UUID only.
    return _ki_writes.setdefault(uid, asyncio.Lock())


async def _ki_write(uid, fn, value):
    async with _ki_lock(uid):
        return await fn(value)


def _ki_payload(uid, link):
    return {
        'uuid': uid, 'label': link['label'], 'active': link['active'],
        'limit_bytes': link['limit_bytes'], 'used_bytes': link['used_bytes'],
        'expires_at': link.get('expires_at'), 'max_connections': link.get('max_connections', 0),
        'variants': deepcopy(link['variants']), 'port': link.get('port', DEFAULT_PORT),
    }


def _ki_same_node(node):
    current = get_node_by_slot(node['slot'])
    return (current and current.get('enabled', True) and current.get('address') == node['address']
            and current.get('id') == node.get('id'))


async def _ki_refresh(state):
    capacity = asyncio.Semaphore(4)

    async def worker(node, ids):
        slot = node['slot']
        remaining = len(ids)
        def fail(count):
            state['failed'] += count
            if slot not in state['failed_slots']:
                state['failed_slots'].append(slot)
        try:
            async with capacity:
                if not _ki_same_node(node) or not (await asyncio.wait_for(test_node_connection(slot), 22)).get('ok'):
                    fail(remaining)
                    return
            for uid in ids:
                async with _ki_lock(uid), capacity:
                    async with LINKS_LOCK:
                        link = LINKS.get(uid)
                        if link is None:
                            state['skipped'] += 1
                            remaining -= 1
                            continue
                        data = _ki_payload(uid, link)
                    if not _ki_same_node(node):
                        fail(remaining)
                        return
                    try:
                        ok = (await asyncio.wait_for(push_user_to_node(slot, data), 22)).get('ok')
                    except Exception:
                        ok = False
                    if ok:
                        state['synced'] += 1
                    else:
                        fail(1)
                    remaining -= 1
        except Exception:
            fail(remaining)

    try:
        async with LINKS_LOCK:
            ids = tuple(LINKS)
        nodes = [n for n in get_all_nodes() if (n.get('address') or '').strip() and n.get('enabled', True)]
        state.update(users=len(ids), nodes=len(nodes), total=len(ids)*len(nodes))
        if ids and nodes:
            await asyncio.gather(*(worker(n, ids) for n in nodes))
        state['status'] = 'done'
    except asyncio.CancelledError:
        state['status'] = 'error'
        raise
    except Exception:
        state['status'] = 'error'


@app.get('/api/inbounds/refresh')
async def ki_refresh_status(_=Depends(require_auth)):
    return JSONResponse(_ki_state, headers={'Cache-Control': 'no-store'})


@app.post('/api/inbounds/refresh')
async def ki_start_refresh(request: Request, _=Depends(require_auth)):
    global _ki_job, _ki_state
    if request.headers.get('x-karasu-action') != 'refresh':
        raise HTTPException(status_code=403, detail='Invalid action')
    if _ki_job is None or _ki_job.done():
        _ki_state = dict(status='running', users=0, nodes=0, total=0, synced=0,
                         failed=0, skipped=0, failed_slots=[])
        _ki_job = asyncio.create_task(_ki_refresh(_ki_state))
    return JSONResponse(_ki_state, status_code=202, headers={'Cache-Control': 'no-store'})


@app.get("/api/nodes")
async def api_list_nodes(_=Depends(require_auth)):
    """لیست همه‌ی ۵ اسلات نود."""
    nodes = get_all_nodes()
    return {
        "nodes": nodes,
        "max_slots": MAX_NODES,
        "used_slots": sum(1 for n in nodes if n.get("address")),
    }


@app.post("/api/nodes")
async def api_add_node(request: Request, _=Depends(require_auth)):
    """افزودن نود به یه اسلات."""
    body = await request.json()
    slot = int(body.get("slot") or 0)
    name = str(body.get("name") or "").strip()
    address = str(body.get("address") or "").strip()
    token = str(body.get("api_token") or "").strip()
    
    # اعتبارسنجی
    if slot < 1 or slot > MAX_NODES:
        raise HTTPException(status_code=400, detail=f"Slot must be between 1 and {MAX_NODES}")
    if not name:
        raise HTTPException(status_code=400, detail="Name is required")
    if not address:
        raise HTTPException(status_code=400, detail="Address is required")
    if not token:
        raise HTTPException(status_code=400, detail="API token is required")
    
    # چک کن اسلات وجود داره
    existing = get_node_by_slot(slot)
    if existing is None:
        raise HTTPException(status_code=404, detail=f"Slot {slot} not found")
    
    # ذخیره توی دیتابیس
    ok = update_node(slot, name, address, token)
    if not ok:
        raise HTTPException(status_code=500, detail="Failed to update node")
    
    # تست اتصال خودکار
    test_result = await test_node_connection(slot)
    
    logger.info(f"[NODE API] Node added to slot {slot}: {name}")
    
    return {
        "ok": True,
        "slot": slot,
        "name": name,
        "test": test_result,
    }


@app.delete("/api/nodes/{slot}")
async def api_remove_node(slot: int, _=Depends(require_auth)):
    """خالی کردن یه اسلات (پاک کردن اطلاعات نود)."""
    if slot < 1 or slot > MAX_NODES:
        raise HTTPException(status_code=400, detail="Invalid slot")
    
    node = get_node_by_slot(slot)
    if node is None:
        raise HTTPException(status_code=404, detail=f"Slot {slot} not found")
    
    ok = clear_node(slot)
    if not ok:
        raise HTTPException(status_code=500, detail="Failed to clear node")
    
    logger.info(f"[NODE API] Slot {slot} cleared")
    return {"ok": True, "slot": slot}


@app.post("/api/nodes/{slot}/test")
async def api_test_node(slot: int, _=Depends(require_auth)):
    """تست اتصال با یه نود."""
    if slot < 1 or slot > MAX_NODES:
        raise HTTPException(status_code=400, detail="Invalid slot")
    
    result = await test_node_connection(slot)
    return result


@app.post("/api/nodes/test-all")
async def api_test_all_nodes(_=Depends(require_auth)):
    """تست همه‌ی نودها."""
    results = await test_all_nodes()
    return {"results": results}


# ═══════════════════════════════════════════════════════════════════════
# 🌐 NODE API — پاسخ به مستر (روی همه پنل‌ها فعاله)
# ═══════════════════════════════════════════════════════════════════════

@app.get("/api/node/handshake")
async def api_node_handshake(request: Request):
    """پاسخ به تست اتصال از مستر.
    
    این endpoint روی همه‌ی پنل‌ها فعاله.
    مستر با فرستادن توکن درخواست می‌ده و این پاسخ می‌ده.
    """
    # توکن رو از هدر بگیر
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    
    if not my_token:
        raise HTTPException(status_code=500, detail="This panel has no API token set")
    if token != my_token:
        logger.warning(f"[NODE] Handshake failed: invalid token from {get_request_ip(request)}")
        raise HTTPException(status_code=401, detail="Invalid token")
    
    # پاسخ با اطلاعات پنل
    async with connections_lock:
        active_conns = len(connections)
    
    return {
        "status": "ok",
        "panel_name": get_panel_name(),
        "panel_flag": get_panel_flag(),
        "panel_role": get_panel_role(),
        "version": PANEL_VERSION,
        "stats": {
            "users_count": len(LINKS),
            "active_connections": active_conns,
            "total_traffic_mb": round(stats["total_bytes"] / (1024 * 1024), 2),
            "uptime": uptime(),
        }
    }


@app.post("/api/node/receive-user")
async def api_node_receive_user(request: Request):
    """دریافت کاربر از مستر.
    
    وقتی مستر یه کاربر جدید می‌سازه، این endpoint روی همه نودها صدا زده
    می‌شه تا کاربر رو اینجا هم بسازه.
    """
    # چک توکن
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        logger.warning(f"[NODE] receive-user: invalid token from {get_request_ip(request)}")
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    uid = body.get("uuid")
    label = body.get("label")
    
    if not uid or not label:
        raise HTTPException(status_code=400, detail="uuid and label are required")
        
        # ⭐ اسم خالص رو بدون پرچم جدا کن + پرچم این نود رو اضافه کن
    import re as _re
    clean_label = _re.sub(r'^[\U0001F1E6-\U0001F1FF]{2}\s+', '', label).strip()
    my_flag = get_panel_flag()
    final_label = f"{my_flag} {clean_label}"
    
    # اگه کاربر از قبل هست، آپدیت کن
    variants = body.get("variants") or default_variants()
    limit_bytes = int(body.get("limit_bytes") or 0)
    expires_at = body.get("expires_at")
    max_connections = int(body.get("max_connections") or 0)
    active = bool(body.get("active", True))  
    
    async with LINKS_LOCK:
        if uid in LINKS:
            # آپدیت
            LINKS[uid]["label"] = final_label
            LINKS[uid]["limit_bytes"] = limit_bytes
            LINKS[uid]["expires_at"] = expires_at
            LINKS[uid]["max_connections"] = max_connections
            LINKS[uid]["variants"] = variants
            LINKS[uid]["active"] = active 
            logger.info(f"[NODE] Updated existing user '{label}' ({uid[:8]})")
        else:
            # ساخت جدید
            LINKS[uid] = {
                "label": final_label, 
                "limit_bytes": limit_bytes,
                "used_bytes": 0,
                "max_connections": max_connections,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "active": active,
                "expires_at": expires_at,
                "variants": variants,
                "port": DEFAULT_PORT,
                "external_config": "",
            }
            logger.info(f"[NODE] Received new user '{label}' ({uid[:8]}) from master")
    
    await save_db()
    return {"status": "ok", "uuid": uid, "action": "created" if uid not in LINKS else "updated"}


@app.get("/api/node/stats")
async def api_node_stats(request: Request):
    """آمار کامل یه نود (برای مستر)."""
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    async with connections_lock:
        active_conns = len(connections)
    
    return {
        "status": "ok",
        "panel_name": get_panel_name(),
        "panel_flag": get_panel_flag(),
        "users_count": len(LINKS),
        "active_connections": active_conns,
        "total_traffic_mb": round(stats["total_bytes"] / (1024 * 1024), 2),
        "uptime": uptime(),
        **{key: value for key, value in _kr_current().items() if key in ("cpu_percent", "memory_percent")},
    }
    
# ═══════════════════════════════════════════════════════════════════════
# 🌐 PANEL ROLE API — مدیریت نقش پنل (Master/Slave)
# ═══════════════════════════════════════════════════════════════════════

@app.get("/api/panel/role")
async def api_get_panel_role(_=Depends(require_auth)):
    """اطلاعات نقش این پنل رو برمی‌گردونه."""
    return {
        "panel_role": CONFIG.get("panel_role", "master"),
        "panel_name": CONFIG.get("panel_name", "Master-Panel"),
        "panel_country": CONFIG.get("panel_country", "nl"),
        "panel_flag": CONFIG.get("panel_flag", "🇳🇱"),
        "my_api_token": CONFIG.get("my_api_token", ""),
        "panel_slot": int(CONFIG.get("panel_slot", 1)),
        "master_url": CONFIG.get("master_url", ""),
        "master_token": CONFIG.get("master_token", ""),
    }


@app.post("/api/panel/role")
async def api_set_panel_role(request: Request, _=Depends(require_auth)):
    """نقش پنل رو عوض می‌کنه (master/slave) + نام و کشور رو آپدیت می‌کنه."""
    body = await request.json()
    
    role = str(body.get("panel_role") or "").strip().lower()
    if role not in ("master", "slave"):
        raise HTTPException(status_code=400, detail="Role must be 'master' or 'slave'")
    
    name = str(body.get("panel_name") or "").strip()[:50]
    country = str(body.get("panel_country") or "").strip().lower()
    
    if not name:
        raise HTTPException(status_code=400, detail="Panel name is required")
    if country not in COUNTRIES:
        raise HTTPException(status_code=400, detail=f"Invalid country code: {country}")
    
    flag = COUNTRIES[country]["flag"]
    
    # آپدیت CONFIG
    CONFIG["panel_role"] = role
    CONFIG["panel_name"] = name
    CONFIG["panel_country"] = country
    CONFIG["panel_flag"] = flag
    
    # ⭐ فیلدهای Master
    if "panel_slot" in body:
        slot = int(body.get("panel_slot") or 1)
        if slot < 1 or slot > MAX_NODES:
            raise HTTPException(status_code=400, detail=f"Slot must be between 1 and {MAX_NODES}")
        CONFIG["panel_slot"] = slot
    
    if "master_url" in body:
        CONFIG["master_url"] = str(body.get("master_url") or "").strip()
    if "master_token" in body:
        CONFIG["master_token"] = str(body.get("master_token") or "").strip()
    
    # ذخیره توی دیتابیس
    await save_db()
    
    logger.info(f"[PANEL] Role updated: {role}, name: {name}, country: {country}")
    
    return {
        "ok": True,
        "panel_role": role,
        "panel_name": name,
        "panel_country": country,
        "panel_flag": flag,
    }

@app.post("/api/panel/regenerate-token")
async def api_regenerate_token(_=Depends(require_auth)):
    """توکن API این پنل رو دوباره تولید می‌کنه.
    
    ⚠️ توجه: اگه این پنل slave باشه و مستر بهش وصل باشه،
    باید توی مستر هم توکن جدید رو وارد کنی.
    """
    new_token = generate_node_token()
    CONFIG["my_api_token"] = new_token
    await save_db()
    
    logger.warning(f"[PANEL] API token regenerated. Old token is now invalid!")
    
    return {
        "ok": True,
        "my_api_token": new_token,
        "warning": "Old token is now invalid. Update it in master panel if this is a slave.",
    }


@app.get("/api/countries")
async def api_list_countries(_=Depends(require_auth)):
    """لیست همه‌ی کشورهای موجود برای انتخاب."""
    countries = []
    for code, data in COUNTRIES.items():
        countries.append({
            "code": code,
            "name": data["name"],
            "flag": data["flag"],
        })
    return {"countries": countries}
    
@app.post("/api/node/delete-user")
async def api_node_delete_user(request: Request):
    """حذف کاربر از این نود (از طرف مستر)."""
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    uid = body.get("uuid")
    if not uid:
        raise HTTPException(status_code=400, detail="uuid is required")
    
    async with LINKS_LOCK:
        LINKS.pop(uid, None)
    await save_db()
    await close_connections_for_link(uid)
    
    logger.info(f"[NODE] Deleted user {uid[:8]} by master request")
    return {"status": "ok", "uuid": uid}

@app.post("/api/node/reset-usage")
async def api_node_reset_usage(request: Request):
    """ریست مصرف کاربر روی این نود."""
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    uid = body.get("uuid")
    if not uid:
        raise HTTPException(status_code=400, detail="uuid is required")
    
    async with LINKS_LOCK:
        if uid in LINKS:
            LINKS[uid]["used_bytes"] = 0
    await save_db()
    
    logger.info(f"[NODE] Reset usage for {uid[:8]} by master request")
    return {"status": "ok", "uuid": uid}


@app.post("/api/node/disable-user")
async def api_node_disable_user(request: Request):
    """غیرفعال کردن کاربر روی این نود."""
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    uid = body.get("uuid")
    if not uid:
        raise HTTPException(status_code=400, detail="uuid is required")
    
    async with LINKS_LOCK:
        if uid in LINKS:
            LINKS[uid]["active"] = False
    await save_db()
    await close_connections_for_link(uid)
    
    logger.info(f"[NODE] Disabled user {uid[:8]} by master request")
    return {"status": "ok", "uuid": uid}
 
@app.get("/api/node/get-usage")
async def api_node_get_usage(request: Request, uuid: str):
    """مصرف یه کاربر رو برمی‌گردونه (برای Master).
    
    Master از Node می‌پرسه: مصرف کاربر X روی تو چقدره؟
    Node جواب می‌ده.
    """
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    async with LINKS_LOCK:
        link = LINKS.get(uuid)
        if link is None:
            raise HTTPException(status_code=404, detail="User not found")
        return {"status": "ok", "used_bytes": int(link.get("used_bytes", 0))}


@app.get("/api/node/get-config")
async def api_node_get_config(request: Request, uuid: str):
    """کانفیگ کاربر رو با پرچم و نام این پنل می‌سازه.
    
    این endpoint روی همه‌ی پنل‌ها (مستر و نود) فعاله.
    مستر با فرستادن uuid، از نود می‌پرسه کانفیگ کاربر چیه.
    """
    # چک توکن
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    # کاربر رو پیدا کن
    async with LINKS_LOCK:
        link = LINKS.get(uuid)
        if link is None:
            raise HTTPException(status_code=404, detail="User not found")
        link = dict(link)
    
    # چک فعال/منقضی
    if not link.get("active", True):
        raise HTTPException(status_code=403, detail="User inactive")
    
    expires_at = parse_expires_at(link.get("expires_at"))
    if expires_at is not None and expires_at < datetime.now(timezone.utc):
        raise HTTPException(status_code=403, detail="User expired")
    
    # کانفیگ‌ها رو بساز (با پرچم و نام این پنل)
    configs = links_for_all_variants(link, uuid)
    
    if not configs:
        raise HTTPException(status_code=404, detail="No configs found")
    
    # اولین کانفیگ رو برگردون
    return {"status": "ok", "config": configs[0]}   


@app.post("/api/node/report-usage")
async def api_node_report_usage(request: Request):
    """دریافت گزارش مصرف از نودها.
    
    هر نود هر ۳۰ ثانیه مصرف کاربراش رو به مستر گزارش می‌ده.
    """
    # چک توکن
    token = request.headers.get("X-Node-Token", "")
    my_token = CONFIG.get("my_api_token", "")
    if not my_token or token != my_token:
        raise HTTPException(status_code=401, detail="Invalid token")
    
    body = await request.json()
    reports = body.get("reports") or []  # لیست [{uuid, used_bytes}, ...]
    
    if not reports:
        return {"status": "ok", "updated": 0}
    
    # ذخیره توی node_usage
    # این نود، slot شماره‌ی خودش رو باید بفرسته
    node_slot = int(body.get("node_slot") or 0)
    if node_slot < 1 or node_slot > MAX_NODES:
        raise HTTPException(status_code=400, detail="Invalid node_slot")
    
    conn = get_db()
    try:
        updated = 0
        now = time.time()
        for rep in reports:
            uid = rep.get("uuid")
            used = int(rep.get("used_bytes") or 0)
            if not uid:
                continue
            # INSERT OR REPLACE (اگه بود آپدیت، اگه نبود بساز)
            conn.execute("""
                INSERT INTO node_usage (uuid, node_slot, used_bytes, last_report)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(uuid, node_slot) DO UPDATE SET
                    used_bytes = excluded.used_bytes,
                    last_report = excluded.last_report
            """, (uid, node_slot, used, now))
            updated += 1
        conn.commit()
                # cache مصرف رو invalidate کن چون نودها آپدیت شدن
        for rep in reports:
            rep_uid = rep.get("uuid")
            if rep_uid:
                invalidate_node_usage_cache(rep_uid)

        logger.info(f"[NODE] Received usage report from slot {node_slot}: {updated} users")
        return {"status": "ok", "updated": updated}
    finally:
        conn.close()    
        
if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=CONFIG["port"])
    
