# AGENTS.md

Bulk-import local `.fit` files into Strava. One-time backfill tool: it
migrates files sitting in a folder, it is not a live sync.

## Flow

1. `main.py` loads `.env`, builds `AppConfig` (fails fast on missing
   `CLIENT_ID`/`CLIENT_SECRET`/`AUTH_CODE`/`FIT_FOLDER`).
2. Pre-sweep (`cleaner.py`): every `.fit` in the folder root is parsed with
   fitparse; non-activity FITs (device logs, monitoring) and distance-less
   "training" sessions are deleted. Parse failures are kept.
3. Upload (`uploader.py`) in waves of 100: files in a wave are POSTed
   back-to-back to `https://www.strava.com/api/v3/uploads` (Strava
   processes them in parallel server-side); every HTTP call goes through
   `client.StravaClient`; `429` -> sleep (Retry-After if
   present, else to the next :00/:15/:30/:45 quota boundary) and retry the
   same file; `409` -> duplicate, file deleted. Quota budgets are tracked
   from the X-RateLimit-* / X-ReadRateLimit-* headers on every response;
   a spent window means sleeping to its reset, never blind retries (429s
   still count toward the daily limits).
4. Each upload is polled (`GET /uploads/{id}`) first ~20s after its POST,
   then at growing intervals (x1.5, cap 90s) until every upload resolves:
   success or duplicate -> local file deleted; error or >40 poll attempts
   -> file moved to `_failed`. Only then does the next wave start. GETs
   are the scarce quota (100 / 15 min, 1,000 / day vs 200 / 2,000 overall),
   which is why polling backs off and waves are sized at 100.
5. A summary prints at the end. Everything is also in `strava_upload.log`.

Auth: the `AUTH_CODE` is a one-time OAuth code. It is exchanged once; tokens
then persist to `.strava_tokens.json` and refresh from then on.

## Layout

One responsibility per file; keep files small.

- `main.py` — entrypoint: logging setup, config validation, pre-sweep, run
- `strava_importer/config.py` — `AppConfig` + env loading/validation; upload
  tuning (wave size, poll backoff, timeouts) are dataclass fields with defaults
- `strava_importer/exceptions.py` — `ConfigError`
- `strava_importer/auth.py` — code exchange + token refresh policy
  (store, expiry, fallbacks); the HTTP goes through `client.post_token`
- `strava_importer/client.py` — `StravaClient`: ALL Strava HTTP — API calls
  and the OAuth token endpoint (URLs, auth header, quota-header tracking);
  callers only decide policy
- `strava_importer/token_store.py` — `TokenInfo`, `TokenStore`, `FileTokenStore`
- `strava_importer/cleaner.py` — pre-sweep: delete non-activity FITs;
  returns the surviving sorted FIT list (the folder is globbed only once)
- `strava_importer/uploader.py` — wave upload + status polling policy, tuned via config
- `strava_importer/utils.py` — `configure_logging`, `parse_retry_after`
- `strava_importer/oauth_catcher.py` — `OAuthCatcher` class: interactive
  login (`python main.py login`) — consent page, local callback server,
  writes `AUTH_CODE` to `.env`, exchanges it for tokens
  (its use of `StravaAuth(token_file=...)` is why that parameter exists)

## Contract — do not break

- Env vars: `CLIENT_ID`, `CLIENT_SECRET`, `AUTH_CODE`, `FIT_FOLDER`;
  `.env` auto-loaded.
- Folder conventions inside `FIT_FOLDER`: `_failed` (failed uploads);
  junk and uploaded/duplicate files are deleted — this is a migration,
  not a copy.
- Log file: `strava_upload.log` (truncated each run).
- Deps: requests, python-dotenv, fitparse, tqdm — add none casually.

## Verify before pushing

Never call the real Strava API in dev — there are no credentials here. The
dummy battery below must stay green:

```bash
.venv/bin/python -m py_compile main.py strava_importer/*.py
.venv/bin/pyflakes main.py strava_importer/*.py
# stop at missing creds
env -u CLIENT_ID -u CLIENT_SECRET -u AUTH_CODE -u FIT_FOLDER .venv/bin/python main.py
# clean empty-folder run, exit 0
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
