#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MCP-сервер «Download API» для ИИ-агентов.

Даёт ИИ-агентам доступ к нашему сервису скачивания контента
(download.ebalo.lol / download.dreampartners.online) как к набору инструментов
в стандарте Model Context Protocol (MCP, https://modelcontextprotocol.io).

Инструменты:
  * download_content    — скачать контент по ссылке (Instagram/TikTok/YouTube/SoundCloud),
                          опционально сконвертировать в MP3 / голосовое / «кружок»
  * transcribe_media    — распознать речь из аудио/видео в текст (по ссылке или файлу)
  * summarize_text      — ИИ-саммари текста
  * clean_text          — привести «грязный» текст распознавания в порядок
  * generate_qr         — создать QR-код (возвращает картинку PNG)
  * decode_qr           — распознать QR-код с картинки (по файлу или ссылке)
  * get_status          — проверка здоровья сервиса
  * supported_platforms — какие площадки и форматы поддерживаются

Транспорт:
  * streamable-http (по умолчанию) — удалённый доступ для агентов.
    Слушает 127.0.0.1:5031, наружу отдаётся через nginx:
    https://download.ebalo.lol/mcp
  * stdio — для локальных агентов (Claude Desktop, Cursor и т.п.):
    python mcp_server.py stdio

Переменные окружения:
  DOWNLOAD_API_BASE     — базовый URL нашего API (по умолчанию http://127.0.0.1:5030)
  DOWNLOAD_PUBLIC_BASE  — публичный базовый URL для прямых ссылок на файлы
                          (по умолчанию https://download.ebalo.lol)
  DOWNLOAD_MCP_PORT     — порт HTTP-транспорта (по умолчанию 5031)
  DOWNLOAD_HTTP_TIMEOUT — таймаут вызова API в секундах (по умолчанию 280)
"""
import io
import mimetypes
import os
import sys
import urllib.parse

import requests

from mcp.server.fastmcp import FastMCP, Image
from mcp.server.transport_security import TransportSecuritySettings

API_BASE = os.environ.get("DOWNLOAD_API_BASE", "http://127.0.0.1:5030")
PUBLIC_BASE = os.environ.get("DOWNLOAD_PUBLIC_BASE", "https://download.ebalo.lol")
HTTP_TIMEOUT = int(os.environ.get("DOWNLOAD_HTTP_TIMEOUT", "280"))

SUPPORTED_FORMATS = ("original", "mp3", "voice", "note")
SUPPORTED_PLATFORMS = (
    "Instagram (посты, Reels, Stories, IGTV)",
    "TikTok (видео и фотосеты)",
    "YouTube (видео, Shorts, аудио-дорожка)",
    "SoundCloud (треки)",
)

mcp = FastMCP(
    "Download API",
    host=os.environ.get("DOWNLOAD_MCP_HOST", "127.0.0.1"),
    port=int(os.environ.get("DOWNLOAD_MCP_PORT", "5031")),
    transport_security=TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=[
            "127.0.0.1", "127.0.0.1:*",
            "localhost", "localhost:*",
            "[::1]", "[::1]:*",
            "download.ebalo.lol", "download.ebalo.lol:*",
            "download.dreampartners.online", "download.dreampartners.online:*",
        ],
        allowed_origins=[
            "https://download.ebalo.lol",
            "https://download.dreampartners.online",
            "http://localhost:*",
        ],
    ),
)


def _http_json(resp):
    try:
        return resp.json()
    except Exception:
        return {}


def _api_json(path, payload):
    return requests.post(API_BASE + path, json=payload, timeout=HTTP_TIMEOUT)


def _api_form(path, fields, files):
    return requests.post(API_BASE + path, data=fields, files=files, timeout=HTTP_TIMEOUT)


def _raise_api_error(resp, data):
    raise ValueError(data.get("error") or f"HTTP {resp.status_code} ({resp.reason})")


@mcp.tool(description="Проверить доступность сервиса скачивания и его статус.")
def get_status() -> dict:
    try:
        resp = requests.get(API_BASE + "/health", timeout=10)
    except Exception as e:
        raise ValueError(f"Сервис недоступен: {e}") from None
    return {"success": True, "http_status": resp.status_code, "data": _http_json(resp)}


@mcp.tool(description="Какие площадки и форматы выгрузки поддерживает сервис скачивания.")
def supported_platforms() -> dict:
    return {
        "success": True,
        "platforms": list(SUPPORTED_PLATFORMS),
        "formats": list(SUPPORTED_FORMATS),
        "formats_help": {
            "original": "исходный файл без конвертации",
            "mp3": "аудио в MP3",
            "voice": "голосовое сообщение (ogg/opus)",
            "note": "видеокружок (mp4)",
        },
    }


@mcp.tool(
    description=(
        "Скачать контент по ссылке. Поддерживаются Instagram, TikTok, YouTube, SoundCloud. "
        "Вернёт список файлов с прямыми ссылками для загрузки."
    )
)
def download_content(url: str, format: str = "original") -> dict:
    url = (url or "").strip()
    if not url:
        raise ValueError("Укажите ссылку (url). Пример: https://www.instagram.com/reel/...")
    if format not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Формат '{format}' не поддерживается. Доступно: {', '.join(SUPPORTED_FORMATS)}"
        )
    try:
        resp = _api_json("/api/download", {"url": url, "format": format})
    except requests.exceptions.Timeout:
        raise ValueError(
            "Сервис скачивания не ответил вовремя (таймаут). Возможно, контент слишком большой — попробуйте ещё раз или другой формат."
        ) from None
    except Exception as e:
        raise ValueError(f"Не удалось связаться с сервисом скачивания: {e}") from None
    data = _http_json(resp)
    if resp.status_code >= 400 or not data.get("success"):
        _raise_api_error(resp, data)
    files = data.get("files", [])
    for f in files:
        if f.get("url", "").startswith("/"):
            f["url"] = PUBLIC_BASE + f["url"]
    return {
        "success": True,
        "task_id": data.get("task_id"),
        "files": files,
        "hint": "Поле files[].url — прямая ссылка на файл, её можно отдать пользователю или скачать.",
    }


@mcp.tool(
    description=(
        "Распознать речь из аудио или видео в текст. Передайте url (прямая ссылка на медиа) "
        "или file_path (путь к локальному файлу)."
    )
)
def transcribe_media(url: str = "", file_path: str = "") -> dict:
    url = (url or "").strip()
    file_path = (file_path or "").strip()
    if not url and not file_path:
        raise ValueError("Передайте url (ссылку на медиа) или file_path (локальный файл).")
    try:
        if file_path:
            if not os.path.exists(file_path):
                raise ValueError(f"Файл не найден: {file_path}")
            mime, _ = mimetypes.guess_type(file_path)
            name = os.path.basename(file_path)
            with open(file_path, "rb") as f:
                resp = _api_form(
                    "/api/transcribe", {}, {"file": (name, f, mime or "application/octet-stream")}
                )
        else:
            resp = _api_json("/api/transcribe", {"url": url})
    except requests.exceptions.Timeout:
        raise ValueError("Сервис не ответил вовремя (таймаут) — возможно, медиа длинное.") from None
    except ValueError:
        raise
    except Exception as e:
        raise ValueError(f"Не удалось связаться с сервисом: {e}") from None
    data = _http_json(resp)
    if resp.status_code >= 400 or not data.get("success"):
        _raise_api_error(resp, data)
    return {"success": True, "text": data.get("text", "")}


@mcp.tool(description="Сделать ИИ-саммари текста. Вернёт краткое содержание на русском языке.")
def summarize_text(text: str) -> dict:
    text = (text or "").strip()
    if not text:
        raise ValueError("Передайте текст (text).")
    try:
        resp = _api_json("/api/summarize", {"text": text})
    except requests.exceptions.Timeout:
        raise ValueError("API не ответил вовремя при создании саммари.") from None
    except Exception as e:
        raise ValueError(f"Не удалось связаться с API: {e}") from None
    data = _http_json(resp)
    if resp.status_code >= 400 or not data.get("success"):
        _raise_api_error(resp, data)
    return {"success": True, "summary": data.get("summary", "")}


@mcp.tool(
    description=(
        "Привести текст в порядок: убрать артефакты распознавания речи, расставить "
        "пунктуацию и заглавные буквы. Вернёт исправленный текст."
    )
)
def clean_text(text: str) -> dict:
    text = (text or "").strip()
    if not text:
        raise ValueError("Передайте текст (text).")
    try:
        resp = _api_json("/api/clean", {"text": text})
    except requests.exceptions.Timeout:
        raise ValueError("API не ответил вовремя при очистке текста.") from None
    except Exception as e:
        raise ValueError(f"Не удалось связаться с API: {e}") from None
    data = _http_json(resp)
    if resp.status_code >= 400 or not data.get("success"):
        _raise_api_error(resp, data)
    return {"success": True, "text": data.get("text", "")}


@mcp.tool(description="Создать QR-код из текста или ссылки. Возвращает изображение PNG.")
def generate_qr(text: str) -> Image:
    text = (text or "").strip()
    if not text:
        raise ValueError("Укажите текст или ссылку для QR-кода.")
    try:
        resp = _api_json("/api/qr", {"text": text})
    except requests.exceptions.Timeout:
        raise ValueError("Таймаут при создании QR-кода.") from None
    except Exception as e:
        raise ValueError(f"Не удалось связаться с сервисом: {e}") from None
    if resp.status_code != 200 or not resp.headers.get("content-type", "").startswith("image/"):
        data = _http_json(resp)
        _raise_api_error(resp, data)
    return Image(data=resp.content, format="png")


@mcp.tool(
    description=(
        "Распознать QR-код с картинки. Передайте file_path (путь к локальному файлу-картинке) "
        "или url (ссылку на картинку с QR-кодом)."
    )
)
def decode_qr(file_path: str = "", url: str = "") -> dict:
    file_path = (file_path or "").strip()
    url = (url or "").strip()
    if not file_path and not url:
        raise ValueError("Передайте file_path или url картинки с QR-кодом.")
    try:
        if file_path:
            if not os.path.exists(file_path):
                raise ValueError(f"Файл не найден: {file_path}")
            mime, _ = mimetypes.guess_type(file_path)
            name = os.path.basename(file_path)
            with open(file_path, "rb") as f:
                resp = _api_form(
                    "/api/qr/decode", {}, {"file": (name, f, mime or "application/octet-stream")}
                )
        else:
            r = requests.get(url, timeout=60)
            r.raise_for_status()
            resp = _api_form(
                "/api/qr/decode",
                {},
                {"file": ("qr.png", io.BytesIO(r.content), "image/png")},
            )
    except requests.exceptions.Timeout:
        raise ValueError("Таймаут при распознавании QR-кода.") from None
    except ValueError:
        raise
    except Exception as e:
        raise ValueError(f"Не удалось получить картинку или связаться с сервисом: {e}") from None
    data = _http_json(resp)
    if resp.status_code >= 400 or not data.get("success"):
        _raise_api_error(resp, data)
    return {"success": True, "text": data.get("text", "")}


if __name__ == "__main__":
    transport = sys.argv[1] if len(sys.argv) > 1 else "streamable-http"
    if transport == "stdio":
        mcp.run(transport="stdio")
    else:
        mcp.run(transport="streamable-http")
