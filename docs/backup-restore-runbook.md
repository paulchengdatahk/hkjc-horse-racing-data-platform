# Backup and Restore Runbook

## Design
- Nightly 00:30 HKT cron runs scripts/backup_db.sh on Lenovo.
- Local dump: ~/backups/hkjc_YYYYMMDD.dump plus sha256 sidecar, 14-day retention.
- Offsite: gs://${BACKUP_BUCKET} (asia-east2, Standard, versioning on,
  public access prevention enforced, lifecycle live 35d / noncurrent 7d).
- Upload identity: service account hkjc-backup-uploader, bucket-level
  roles/storage.objectCreator only, IAM condition limits object names to
  hkjc_*.dump and hkjc_*.dump.sha256. No get/list/delete. No project roles.
- Key file: ~/.hkjc-backup-uploader-key.json on Lenovo only, chmod 600, never in Git.
- Upload uses ifGenerationMatch=0, existing objects cannot be overwritten.
- RPO: one day worst case, race data replayable from raw HTML.
- RTO: dump restore is minutes, full stack rebuild target under one hour.

## Verify backup chain
- tail ~/backups/backup.log, expect "offsite upload ok" and "backup ok".
- From Mac with owner account: gcloud storage ls -l gs://${BACKUP_BUCKET}

## Restore drill (safe, does not touch production)
1. Mac: gcloud storage cp gs://${BACKUP_BUCKET}/hkjc_YYYYMMDD.dump ./
2. Mac: scp dump to <user>@<production-host>:/tmp/
3. Lenovo: sha256sum the dump, compare with .sha256 sidecar.
4. Lenovo: CREATE DATABASE hkjc_restore_test;
5. pg_restore -U postgres -d hkjc_restore_test --no-owner < dump
6. Compare row counts raw.race, raw.race_result, raw.sectional_result,
   raw.dividend, raw.vet_record, raw.vet_database, mart.race_summary
   between hkjc and hkjc_restore_test.
7. DROP DATABASE hkjc_restore_test; remove /tmp files.
- First drill passed 2026-12-19, all counts matched.

## Real disaster recovery
1. New machine: install Docker, clone repo, recreate .env with fresh secrets.
2. docker compose up -d postgres, wait healthy.
3. Download latest dump from bucket with owner Google account (MFA).
4. pg_restore into hkjc database, verify counts as in drill.
5. Restore data/ raw HTML from local copy if available, else re-crawl.
6. Start full stack, unpause DAG, trigger manual run for latest race date.
7. Rotate service account key, Discord webhook, and all .env secrets.
