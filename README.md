Vibe coding project for now. Will write properly later. Terrible code at the moment, only wanted it to work for a start.

# FIT File to Strava Uploader

This script uploads `.fit` files from any source to your Strava account. It works with FIT files from Garmin, Wahoo, Polar, Suunto, or any other device that exports FIT format. The uploader is designed to be robust, handling rate limits, duplicates, and other potential issues.

## Features

-   **Bulk Upload:** Uploads all `.fit` files from a directory.
-   **Rate Limit Handling:** Automatically handles Strava's rate limits, backing off when required.
-   **Duplicate Detection:** Skips files that have already been uploaded.
-   **Junk File Filtering:** Pre-scans and deletes non-activity FIT files (like device logs) to save API quota.
-   **Progress Bars:** Shows progress for both the pre-sweep and the upload process.
-   **After-Action Reports:** Provides a summary of what was done after each step.
-   **Error Handling:** Moves failed uploads to a `_failed` folder for manual inspection.

## Setup

1.  **Clone the repository:**
    ```bash
    git clone https://github.com/Sela12/garmin-to-strava-migrator.git
    cd strava-fit-uploader
    ```

2.  **Install dependencies:**
    ```bash
    pip install -r requirements.txt
    ```

3.  **Get your Strava API credentials:**
    -   Go to [https://www.strava.com/settings/api](https://www.strava.com/settings/api) and create a new application.
    -   You'll get a **Client ID** and a **Client Secret**.

4.  **Create your `.env` file:**
    
    Create a `.env` file in the project root with your Strava API credentials:
    
    ```bash
    cp .env.example .env
    ```
    
    Edit the `.env` file and add your Client ID and Secret (leave AUTH_CODE empty for now):
    ```
    CLIENT_ID=your_client_id
    CLIENT_SECRET=your_client_secret
    AUTH_CODE=
    FIT_FOLDER=/path/to/your/fit/files
    ```

5.  **Authorize the application:**

    **Option A: Automated OAuth (Recommended)**

    Run the built-in login command to handle authorization automatically:

    ```
    python main.py login
    ```

    This will:
    1. Read your `CLIENT_ID` and `CLIENT_SECRET` from the `.env` file
    2. Start a local web server on `http://localhost:53682`
    3. Open your browser to Strava's authorization page
    4. Catch the authorization code when you approve the application
    5. Exchange the code for access and refresh tokens
    6. **Automatically update your `.env` file** with the `AUTH_CODE`
    7. **Save tokens to `.strava_tokens.json`** for future use

    After running this once, the uploader will automatically refresh tokens as needed, so you won't need to re-authorize.

    **Option B: Manual Authorization**
    
    If you prefer to authorize manually or the automated script doesn't work:
    
    1. Open the following URL in your browser, replacing `YOUR_CLIENT_ID` with your actual Client ID:
       ```
       https://www.strava.com/oauth/authorize?client_id=YOUR_CLIENT_ID&response_type=code&redirect_uri=http://localhost:53682/callback&approval_prompt=auto&scope=activity:read,activity:write
       ```
    2. After authorizing, you'll be redirected to a URL like `http://localhost:53682/callback?code=YOUR_AUTH_CODE`
    3. Copy the `code` value from the URL (this is your **Authorization Code**)
    4. Manually paste it into your `.env` file as `AUTH_CODE=your_auth_code`

    **Important:** The `.env` file contains sensitive credentials and is automatically excluded from git via `.gitignore`. Never commit this file to version control.

6.  **Getting your FIT files**

    The uploader works with FIT files from any source. Choose the option that matches your device:

    **Option 1: From Any Device/Folder**
    
    Simply point `FIT_FOLDER` in your `.env` file to any folder containing `.fit` files. The uploader will process all FIT files it finds, regardless of the source device.

    **Option 2: Export from Garmin Connect**

    1.  Go to [https://www.garmin.com/en-US/account/datamanagement/](https://www.garmin.com/en-US/account/datamanagement/).
    2.  Select "Export Your Data".
    3.  Request an export of your data. This can take a while (often several hours).
    4.  Once your data is ready, you will receive an email with a download link.
    5.  Download and unzip the file. Inside, you will find a folder named `DI_CONNECT/DI-Connect-Fitness-Uploaded-Files`. This folder contains your `.fit` files.
    6.  Set the `FIT_FOLDER` in your `.env` file to the path of this folder.

    **Option 3: Export from Wahoo ELEMNT**

    1.  Connect your Wahoo device to your computer via USB.
    2.  Navigate to the device storage and locate the `.fit` files (usually in a `workouts` or similar folder).
    3.  Copy the FIT files to a local folder.
    4.  Set the `FIT_FOLDER` in your `.env` file to the path of that folder.

    **Option 4: Export from Polar Flow**

    1.  Log in to [https://flow.polar.com](https://flow.polar.com).
    2.  Go to your training diary and select the activities you want to export.
    3.  Export each activity (Polar allows downloading as FIT or other formats).
    4.  Collect all FIT files into a single folder.
    5.  Set the `FIT_FOLDER` in your `.env` file to the path of that folder.

    **Option 5: Export from Suunto**

    1.  Log in to [https://www.suunto.com](https://www.suunto.com).
    2.  Navigate to your training log and export activities (check if batch export is available).
    3.  Download the FIT files to a local folder.
    4.  Set the `FIT_FOLDER` in your `.env` file to the path of that folder.

    **Note:** Some devices may require third-party tools or manual synchronization to extract FIT files. Check your device's documentation for specific export instructions.

## Usage

Simply run the `main.py` script:

```bash
python main.py
```

The script will:
1.  Perform a pre-sweep to delete junk files.
2.  Upload the remaining FIT files to Strava.
3.  Provide summary reports for both steps.

## Technical Architecture

This section explains how the uploader works internally, for developers interested in extending or understanding the codebase.

### Overall Flow

```
┌─────────────────────────────────┐
│  main.py                        │
│  - Load .env config             │
│  - Initialize logging           │
└──────────┬──────────────────────┘
           │
           ├─→ delete_junk() (Pre-sweep)
           │   └─ Parse FIT files, delete non-activities
           │
           └─→ StravaUploader.run() (Upload)
                  ├─ wave of 100: POST /uploads (sleep + retry on 429)
                  └─ poll GET /uploads/{id} with backoff until wave drains
```

### Core Components

#### 1. **Authentication & Token Management** (`auth.py`, `token_store.py`)

- **TokenStore abstraction**: Decouples token persistence from auth logic
  - `FileTokenStore`: Persists tokens to `.strava_tokens.json`
  
- **StravaAuth class**: Manages OAuth flow
  - `exchange_code()`: Exchanges auth code for access token
  - `refresh()`: Renews expired tokens using refresh token
  - `ensure_token()`: Always returns a valid token (refreshing if needed)

#### 2. **Wave Uploader** (`uploader.py` + `client.py`)

All Strava HTTP lives in `StravaClient` (`client.py`): URLs, auth header, timeouts, JSON parsing and reading the live quota budgets from the `X-RateLimit-*` headers. `StravaUploader` keeps the scheduling policy, tuned by `AppConfig` fields with defaults (`wave_size=100`, `poll_first_wait=20`, `poll_backoff_factor=1.5`, `poll_interval_cap=90`, `max_poll_attempts=40`, `request_timeout=60`).

Files are uploaded in waves of 100 — POST a batch back-to-back, then poll the batch until it drains. Status GETs are the scarce quota (default 100 per 15 min / 1,000 per day; POSTs only draw on the 200 / 2,000 overall budget), so each upload is first checked ~20s after POST and then with growing backoff:

1. **Per file (POST phase)**: multipart form with `data_type=fit` to Strava's upload endpoint
   - `201` → accepted, added to the wave; `409` → duplicate (file deleted); `429` → sleep to the next 15-minute quota boundary and retry the same file (budgets tracked live from Strava's rate-limit headers)
2. **Poll phase**: `GET /uploads/{id}` first ~20s after POST, then at growing intervals (x1.5, capped at 90s) until Strava reports `activity_id`, duplicate, or error (gives up after 40 attempts)
3. **Outcome**: success/duplicate → local file deleted; failure → file moved to `_failed`

#### 3. **Pre-sweep** (`cleaner.py`)

Non-activity FIT files (device logs, monitoring data) are parsed with fitparse and deleted before uploading, saving API quota. Files that fail to parse are kept. `delete_junk()` prints the pre-sweep report and returns the surviving FIT paths (sorted) — the uploader uploads exactly that list, so the folder is globbed only once.

#### 4. **File Organization**

- **`_failed/`**: Files that failed to upload; retained for manual inspection
- **Root folder**: Successfully uploaded and duplicate files are deleted; junk files are deleted by the pre-sweep (this is a migration, not a copy)

#### 5. **Logging**

- **Log file**: `strava_upload.log` (truncated at startup) records every per-file outcome plus the run summaries.

### Why This Architecture?

**Waves, Not Concurrency**: Strava's quota is the bottleneck, and its scarce currency is status GETs (100 per 15 min / 1,000 per day). Waves of 100 POSTs followed by backoff polling spend ~1–2 GETs per file instead of ~10 — roughly 5–10× more files per day in straight-line code, no asyncio.

**Token Persistence**: Tokens are refreshed automatically; once authorized, the script runs unattended. Tokens are persisted to `.strava_tokens.json` so re-running doesn't require re-authorization.

**Pre-sweep Deletion**: Device exports often contain non-activity FIT files (device logs, firmware updates, monitoring data). The pre-sweep deletes them before they can waste upload quota.
