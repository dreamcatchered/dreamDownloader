#!/usr/bin/env bash
# Установка MCP-сервера Download API на сервер (Debian/Ubuntu, root).
# Запускать из папки mcp: bash install.sh
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
PYTHON=python3

echo "[1/4] Создаю виртуальное окружение..."
if [ ! -d "$DIR/.venv" ]; then
  "$PYTHON" -m venv "$DIR/.venv"
fi

echo "[2/4] Устанавливаю зависимости..."
"$DIR/.venv/bin/pip" install --upgrade pip
"$DIR/.venv/bin/pip" install -r "$DIR/requirements.txt"

echo "[3/4] Ставлю systemd-сервис..."
cp "$DIR/mcp-download.service" /etc/systemd/system/mcp-download.service
systemctl daemon-reload
systemctl enable mcp-download.service

echo "[4/4] Запускаю сервис..."
systemctl restart mcp-download.service
sleep 3
systemctl status mcp-download.service --no-pager | head -12

echo
echo "Готово. Локально: http://127.0.0.1:5031"
echo "Снаружи (через nginx): https://download.ebalo.lol/mcp"
echo
echo "Локальный тест stdio:  $DIR/.venv/bin/python $DIR/mcp_server.py stdio"