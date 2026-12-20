#!/usr/bin/env bash
set -euo pipefail
cd "$HOME/side_project/hkjc"
mkdir -p "$HOME/backups"
stamp=$(date +%Y%m%d)
out="$HOME/backups/hkjc_${stamp}.dump"
tmp="${out}.tmp"
docker compose exec -T postgres pg_dump -U postgres -Fc hkjc > "$tmp"
mv "$tmp" "$out"
sha256sum "$out" > "${out}.sha256"
find "$HOME/backups" -name 'hkjc_*.dump' -mtime +14 -delete
find "$HOME/backups" -name 'hkjc_*.dump.sha256' -mtime +14 -delete
if python3 scripts/upload_backup.py "$out" "${out}.sha256"; then
  echo "$(date -Is) offsite upload ok gs://${BACKUP_BUCKET}/$(basename "$out")"
else
  echo "$(date -Is) offsite upload FAILED for $out" >&2
  exit 1
fi
echo "$(date -Is) backup ok $out $(stat -c%s "$out") bytes"
