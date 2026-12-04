#!/usr/bin/env bash
# One-time setup of a node (run as root inside the container, from the project folder):
#
#   bash scripts/setup-node.sh <NODE_ID> "<PEERS>" [PORT]
#   e.g.  bash scripts/setup-node.sh 1 "1=http://10.0.0.11:80,2=http://10.0.0.12:80,3=http://10.0.0.13:80" 80
#
# Installs MySQL 8 + Node.js, creates the database and app user, writes .env,
# and registers the app as a systemd service (mco2) that starts on boot.
set -euo pipefail

NODE_ID="${1:?NODE_ID (1, 2 or 3) required}"
PEERS="${2:?PEERS required, e.g. 1=http://ip1:80,2=http://ip2:80,3=http://ip3:80}"
PORT="${3:-80}"
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DB_PASS="mco2_$(head -c 6 /dev/urandom | od -An -tx1 | tr -d ' \n')"

echo "== Node $NODE_ID: installing packages"
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q mysql-server curl ca-certificates git

NODE_MAJOR=$( (node -v 2>/dev/null || echo v0) | sed 's/v\([0-9]*\).*/\1/')
if [ "$NODE_MAJOR" -lt 18 ]; then
  echo "== installing Node.js 20"
  curl -fsSL https://deb.nodesource.com/setup_20.x | bash -
  apt-get install -y -q nodejs
fi
node -v

echo "== starting MySQL"
systemctl enable --now mysql

echo "== creating database and app user"
mysql -uroot <<SQL
CREATE USER IF NOT EXISTS 'mco2'@'localhost' IDENTIFIED WITH mysql_native_password BY '${DB_PASS}';
ALTER USER 'mco2'@'localhost' IDENTIFIED WITH mysql_native_password BY '${DB_PASS}';
GRANT ALL PRIVILEGES ON mco2.* TO 'mco2'@'localhost';
FLUSH PRIVILEGES;
SQL
mysql -uroot < "$APP_DIR/sql/schema.sql"

echo "== writing .env"
cat > "$APP_DIR/.env" <<ENV
NODE_ID=$NODE_ID
PORT=$PORT
PEERS=$PEERS
SPLIT_YEAR=1997
ISOLATION_LEVEL=READ COMMITTED
DB_HOST=127.0.0.1
DB_PORT=3306
DB_NAME=mco2
DB_USER=mco2
DB_PASSWORD=$DB_PASS
ENV

echo "== installing app dependencies"
cd "$APP_DIR" && npm install --omit=dev --no-audit --no-fund

echo "== registering systemd service 'mco2'"
cat > /etc/systemd/system/mco2.service <<UNIT
[Unit]
Description=STADVDB MCO2 node $NODE_ID
After=network-online.target mysql.service
Requires=mysql.service

[Service]
WorkingDirectory=$APP_DIR
ExecStart=$(command -v node) server.js
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable mco2

echo
echo "Done. Next:"
echo "  1. Load the data:   cd $APP_DIR && node scripts/load-data.js data/trans.csv.gz"
echo "  2. Start the app:   systemctl start mco2     (logs: journalctl -u mco2 -f)"
echo "  3. Open http://<this node's address>:$PORT"
