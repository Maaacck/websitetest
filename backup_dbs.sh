#!/bin/bash

# === CONFIG ===
BACKUP_DIR="/home/s/sc/scmg/db_backups"
MYSQL_USER="scmg"
MYSQL_DB="creek_data"
SQLITE_DB="/home/s/sc/scmg/notifications_frontend/creek_data.db"
DATESTAMP=$(date +%Y-%m-%d_%H-%M-%S)

# === CREATE BACKUP DIR IF NEEDED ===
mkdir -p "$BACKUP_DIR"

# === MYSQL BACKUP ===
mysqldump -u $MYSQL_USER -p"$MYSQL_PASSWORD" --databases $MYSQL_DB > "$BACKUP_DIR/mysql_backup_$DATESTAMP.sql"

# === SQLITE BACKUP ===
cp "$SQLITE_DB" "$BACKUP_DIR/sqlite_backup_$DATESTAMP.db"

# === CLEANUP: keep only the 3 most recent backups ===
cd "$BACKUP_DIR"
ls -tp | grep -v '/$' | tail -n +7 | xargs -r rm --

