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
import uuid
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
