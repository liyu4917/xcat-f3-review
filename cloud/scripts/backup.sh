#!/bin/bash
# XCAT 每日自动备份：数据库 + 代码，保留最近 14 天
set -e
BACKUP_DIR=/root/xcat-backups
mkdir -p "$BACKUP_DIR"
STAMP=$(date +%Y%m%d-%H%M)
docker exec xcat-postgres pg_dump -U xcat xcat | gzip > "$BACKUP_DIR/xcat-db-$STAMP.sql.gz"
cd /root && tar -czf "$BACKUP_DIR/xcat-code-$STAMP.tar.gz" --exclude="xcat-cloud/.venv" xcat-cloud
find "$BACKUP_DIR" -name "*.gz" -mtime +14 -delete
echo "backup done: $STAMP"
