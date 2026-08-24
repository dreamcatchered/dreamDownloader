# MCP-сервер Download API для ИИ-агентов

ИИ-агенты (Claude, Cursor, другие MCP-клиенты) получают доступ к нашему сервису
скачивания контента и обработки медиа как к набору готовых инструментов.
Сервер обращается к нашему API на `download.ebalo.lol` (внутри — к
`http://127.0.0.1:5030`).

## Возможности

| Инструмент            | Что делает |
| --------------------- | ---------- |
| `download_content`    | Скачивает контент по ссылке (Instagram, TikTok, YouTube, SoundCloud); опционально конвертирует в MP3 / голосовое / видеокружок |
| `transcribe_media`    | Распознаёт речь из аудио/видео в текст (по ссылке или файлу) |
| `summarize_text`      | Делает ИИ-саммари текста |
| `clean_text`          | Приводит «грязный» текст распознавания в порядок |
| `generate_qr`         | Создаёт QR-код (картинка PNG) |
| `decode_qr`           | Распознаёт QR-код с картинки |
| `get_status`          | Проверяет доступность сервиса |
| `supported_platforms` | Список поддерживаемых площадок и форматов |

Форматы для `download_content`: `original` (по умолчанию), `mp3`, `voice`, `note`.

## Подключение

### Удалённо через HTTP (любой агент)

URL MCP-сервера:

```
https://download.ebalo.lol/mcp
```

Пример конфига MCP-клиента:

```json
{
  "mcpServers": {
    "download-api": {
      "url": "https://download.ebalo.lol/mcp"
    }
  }
}
```

### Локально через stdio (Claude Desktop, Cursor)

Пути ниже — для сервера. Если запускаете локально, укажите свой путь.

Claude Desktop (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "download-api": {
      "command": "/root/projects/down/mcp/.venv/bin/python",
      "args": ["/root/projects/down/mcp/mcp_server.py", "stdio"]
    }
  }
}
```

Cursor (`.cursor/mcp.json` или через настройки MCP):

```json
{
  "mcpServers": {
    "download-api": {
      "command": "/root/projects/down/mcp/.venv/bin/python",
      "args": ["/root/projects/down/mcp/mcp_server.py", "stdio"]
    }
  }
}
```

## Установка на сервер

```bash
cd /root/projects/down/mcp
bash install.sh
```

Скрипт создаст venv, поставит зависимости и поднимет сервис `mcp-download`
(streamable-http на `127.0.0.1:5031`). nginx уже отдаёт его наружу на
`https://download.ebalo.lol/mcp`.

## Запуск вручную

```bash
# HTTP-транспорт
/root/projects/down/mcp/.venv/bin/python /root/projects/down/mcp/mcp_server.py

# stdio-транспорт
/root/projects/down/mcp/.venv/bin/python /root/projects/down/mcp/mcp_server.py stdio
```

Переменные окружения (все опциональны):

| Переменная             | По умолчанию                 | Описание |
| ---------------------- | ---------------------------- | -------- |
| `DOWNLOAD_API_BASE`    | `http://127.0.0.1:5030`      | Внутренний URL нашего API |
| `DOWNLOAD_PUBLIC_BASE` | `https://download.ebalo.lol` | Публичный URL для прямых ссылок на файлы |
| `DOWNLOAD_MCP_PORT`    | `5031`                       | Порт HTTP-транспорта |
| `DOWNLOAD_HTTP_TIMEOUT`| `280`                        | Таймаут вызова API (сек) |

MCP не хранит отдельную AI-логику: `summarize_text` и `clean_text` вызывают
`/api/summarize` и `/api/clean`. Ключ, модель, промпты и обработка ошибок
находятся только в основном API/боте.

## OpenAPI

Машиночитаемая спецификация нашего API — [`openapi.yaml`](openapi.yaml).
По ней можно автоматически генерировать клиенты и инструменты для LLM
(см. исследование по автоматизации MSP-инструментов).

## Подключение ИИ-сайта

Как подключить ИИ-сайт (чат-бот, агента, веб-сервис) к нашему MCP —
код на Node.js и Python, примеры для агентных платформ и сценарии
использования: [`connect-ai-site.md`](connect-ai-site.md).

## Проверка

```bash
# статус сервиса
systemctl status mcp-download

# лог
journalctl -u mcp-download -f

# быстрый тест API (на самом сервере)
curl -s http://127.0.0.1:5030/health
```
