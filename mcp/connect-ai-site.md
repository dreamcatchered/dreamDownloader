# Как подключить ИИ-сайт к нашему MCP-серверу

Наш MCP-сервер превращает сервис скачивания контента (`download.ebalo.lol`) в набор
готовых инструментов для ИИ-агентов. Любой ИИ-сайт (чат-бот с LLM, агент,
ассистент) может за пару минут научиться **скачивать видео/аудио по ссылке,
расшифровывать речь в текст, делать саммари, чистить текст и работать с QR-кодами**.

Сайт подключается одним способом, инструменты появляются у модели автоматически —
ничего в промпт дописывать не обязательно.

---

## 1. Точка подключения

| Транспорт | URL / команда | Для кого |
| --- | --- | --- |
| **Streamable HTTP (удалённо)** | `https://download.ebalo.lol/mcp` | Веб-сайты, бэкенды, агентные платформы |
| **stdio (локально)** | `/root/projects/down/mcp/.venv/bin/python /root/projects/down/mcp/mcp_server.py stdio` | Claude Desktop, Cursor, локальные агенты |

HTTP-транспорт слушает на сервере порт `5031` (наружу отдаёт nginx), сервис
`mcp-download` поднят с автозапуском.

> Для внутренних вызовов наш MCP-сервер сам ходит в наш API на `127.0.0.1:5030`.
> Сайту никакие ключи не нужны — доступ уже открыт.

---

## 2. Что умеет сервер (инструменты)

| Инструмент | Назначение | Параметры |
| --- | --- | --- |
| `download_content` | Скачать контент: Instagram, TikTok, YouTube, SoundCloud | `url` (обязательно), `format`: `original`, `mp3`, `voice`, `note` |
| `transcribe_media` | Речь в текст из аудио/видео | `url` или `file_path` |
| `summarize_text` | ИИ-саммари текста | `text` |
| `clean_text` | Привести «грязный» текст в порядок | `text` |
| `generate_qr` | Создать QR-код (возвращает картинку PNG) | `text` |
| `decode_qr` | Распознать QR-код с картинки | `file_path` или `url` |
| `get_status` | Проверка доступности сервиса | — |
| `supported_platforms` | Список площадок и форматов | — |

`download_content` возвращает JSON:

```json
{
  "success": true,
  "task_id": "api_xxxx",
  "files": [
    {
      "name": "video.mp4",
      "size": 72502359,
      "type": "video",
      "url": "https://download.ebalo.lol/api/file/api_xxxx/video.mp4"
    }
  ]
}
```

Поле `files[].url` — **прямая ссылка на файл**. Её можно отдать пользователю сайта
или скачать со стороны бэкенда.

---

## 3. Быстрое подключение из кода

### Node.js / TypeScript

```bash
npm install @modelcontextprotocol/sdk
```

```ts
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

const transport = new StreamableHTTPClientTransport(
  new URL("https://download.ebalo.lol/mcp")
);
const client = new Client({ name: "my-ai-site", version: "1.0.0" });
await client.connect(transport);

// список инструментов (можно скормить модели как function calling)
const { tools } = await client.listTools();

// вызвать инструмент
const res = await client.callTool({
  name: "download_content",
  arguments: { url: "https://www.instagram.com/reel/xxx", format: "original" }
});
console.log(res.content); // [{ type: "text", text: "{...}" }]
```

### Python

```bash
pip install "mcp>=1.8,<2"
```

```python
import asyncio, json
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

async def main():
    async with streamablehttp_client("https://download.ebalo.lol/mcp") as (read, write, get_session_id):
        async with ClientSession(read, write) as session:
            await session.initialize()

            tools = await session.list_tools()
            names = [t.name for t in tools.tools]  # download_content, transcribe_media, ...

            res = await session.call_tool("download_content", {
                "url": "https://www.instagram.com/reel/xxx",
                "format": "original",
            })
            text = res.content[0].text
            data = json.loads(text)
            print(data["files"][0]["url"])  # прямая ссылка на файл

asyncio.run(main())
```

---

## 4. Подключение через агентные платформы

Многие платформы умеют подключать MCP-серверы просто по URL — впишите туда
`https://download.ebalo.lol/mcp`:

- **Claude Desktop / Claude.ai** — Remote MCP: `https://download.ebalo.lol/mcp`
- **Cursor** — MCP → «Add server» → URL
- **Cline / Roo Code / Continue** — MCP → URL
- **OpenCode** — конфиг `mcp` в `opencode.json`:

```json
{
  "mcp": {
    "download": {
      "type": "remote",
      "url": "https://download.ebalo.lol/mcp"
    }
  }
}
```

- **n8n** — MCP Client-нода (Streamable HTTP) → URL
- **LangChain / LangGraph** — `MultiServerMCPClient` → `{"url": "https://download.ebalo.lol/mcp"}`

---

## 5. Локальное подключение через stdio

Если агент запускается на самом сервере (или у вас есть доступ), удобнее stdio:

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

---

## 6. Сценарий: «скачай видео по ссылке»

Пример того, как агент на вашем сайте использует инструменты:

1. Пользователь пишет: *«Скачай это видео и дай ссылку»* + ссылка на Reel/Short.
2. Модель выбирает инструмент `download_content(url, format="original")`.
3. MCP-сервер качает файл через наш API и возвращает `files[].url`.
4. Сайт показывает пользователю прямую ссылку на файл (или файл целиком).

Для «дай в mp3» — тот же инструмент с `format="mp3"`. Для «что там говорят» —
`transcribe_media(url)` → текст. Потом можно `summarize_text` или `clean_text`.

---

## 7. Рекомендуемый системный промпт (для чат-сайтов)

Если сайт сам управляет инструментами, пропишите модели подсказку:

```
У тебя есть доступ к сервису скачивания контента (MCP).
- download_content(url, format): скачивает видео/аудио с Instagram, TikTok,
  YouTube, SoundCloud. format: original | mp3 | voice | note. Возвращает прямую
  ссылку на файл — отдай её пользователю.
- transcribe_media(url|file_path): распознаёт речь в текст.
- summarize_text(text): краткое саммари текста.
- clean_text(text): убирает артефакты распознавания.
- generate_qr(text) / decode_qr(file_path|url): QR-коды.
Всегда проверяй, что в ответе success=true, иначе покажи пользователю error.
```

---

## 8. Важно знать

- **Ошибки** приходят как понятный текст в `error` — показывайте его пользователю
  как есть, агент сам подскажет, что поправить.
- **Саммари/чистка** проходят через `/api/summarize` и `/api/clean`; MCP не
  вызывает NVIDIA напрямую и не дублирует AI-логику бота.
- **Скачивание** больших файлов может занять до 4–5 минут — закладывайте
  таймаут на клиенте и не блокируйте UI.
- **Файлы во временном кэше** (`api_files/`) живут ограниченное время — ссылку
  лучше отдавать сразу или скачивать файл на свою сторону.
- **Площадки**: Instagram (посты, Reels, Stories, IGTV), TikTok, YouTube
  (видео/Shorts/аудио), SoundCloud.

---

## 9. Связанные файлы

- `openapi.yaml` — OpenAPI-спецификация нашего REST API (для генерации клиентов).
- `mcp_server.py` — исходник MCP-сервера.
- `README.md` — установка и настройка самого сервера.
- `mcp-download.service` — systemd-юнит.
