# AGENTS.md

Bulk-import local `.fit` files into Strava. One-time backfill tool: it
migrates files sitting in a folder, it is not a live sync.

## Flow

1. `main.py` loads `.env`, builds `AppConfig` (fails fast on missing
   `CLIENT_ID`/`CLIENT_SECRET`/`AUTH_CODE`/`FIT_FOLDER`).
2. Pre-sweep (`cleaner.py`): every `.fit` in the folder root is parsed with
   fitparse; non-activity FITs (device logs, monitoring) and distance-less
   "training" sessions move to `_junk`.
3. Upload (`async_core.py`): a queue feeds `MAX_CONCURRENT` aiohttp workers.
   Each file: rate-limiter permit -> OAuth token -> multipart POST to
   `https://www.strava.com/api/v3/uploads`.
4. Result handling: 201 -> the upload id goes to one central status poller
   (`poller.py`) which polls `/uploads/{id}` until Strava reports
   activity/duplicate/error; 409 -> duplicate, file deleted; 429 -> backoff
   and re-queue; failure -> `_failed`; success/duplicate -> file deleted.
5. A summary prints at the end. Everything is also in `strava_upload.log`.

Auth: the `AUTH_CODE` is a one-time OAuth code. It is exchanged once; tokens
then persist to `.strava_tokens.json` and refresh from then on. Throughput is
bounded by Strava's quota (100 uploads / 15 min), not by `MAX_CONCURRENT`.

## Layout

One responsibility per file; keep files small.

- `main.py` — entrypoint: logging setup, config validation, pre-sweep, run
- `strava_importer/config.py` — `AppConfig` + env loading/validation
- `strava_importer/exceptions.py` — `ConfigError`
- `strava_importer/auth.py` — code exchange + token refresh (requests)
- `strava_importer/token_store.py` — `TokenInfo`, `TokenStore`, `FileTokenStore`
- `strava_importer/limiter.py` — 15-min/daily request windows, synced from
  Strava `X-RateLimit-*` headers
- `strava_importer/poller.py` — single background status-polling task
- `strava_importer/cleaner.py` — pre-sweep junk filter
- `strava_importer/async_core.py` — queue + workers + per-file outcome handling
- `strava_importer/utils.py` — `configure_logging`, `parse_retry_after`
- `archived_scripts/` — one-off dev/diagnostics; do not modify (its
  `oauth_catcher.py` is why `StravaAuth(token_file=...)` still exists)

## Contract — do not break

- Env vars: `CLIENT_ID`, `CLIENT_SECRET`, `AUTH_CODE`, `FIT_FOLDER`,
  `MAX_CONCURRENT` (default 5); `.env` auto-loaded.
- Folder conventions inside `FIT_FOLDER`: `_junk` (non-activities),
  `_failed` (failed uploads), `_processing`; uploaded/duplicate files are
  deleted — this is a migration, not a copy.
- Log file: `strava_upload.log` (truncated each run).
- Deps: requests, python-dotenv, fitparse, aiohttp, tqdm — add none casually.

## Verify before pushing

Never call the real Strava API in dev — there are no credentials here. The
dummy battery below must stay green:

```bash
.venv/bin/python -m py_compile main.py strava_importer/*.py
.venv/bin/pyflakes main.py strava_importer/*.py
# stop at missing creds
env -u CLIENT_ID -u CLIENT_SECRET -u AUTH_CODE -u FIT_FOLDER .venv/bin/python main.py
# stop at missing folder, then clean empty-folder exit 0
CLIENT_ID=x CLIENT_SECRET=y AUTH_CODE=*** FIT_FOLDER=/empty .venv/bin/python main.py
```

All runs must exit 0 with the exact stop messages ("Missing Strava
credentials...", "FIT_FOLDER is missing or does not exist: ...").

## House rules

- Shrink by deleting and simplifying. Never by merging modules into bigger
  files (SRP + KISS).
- Keep log/summary wording stable; it is the only record of what happened.
- No network calls without user-run credentials; the user merges PRs, agents
  do not merge.
