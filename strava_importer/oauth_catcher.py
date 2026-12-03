"""Interactive Strava login.

`OAuthCatcher` opens Strava's consent page, runs a local callback server
to catch the one-time authorization code, saves it to `.env` and exchanges
it for tokens. `main.py login` uses it when starting fresh or when the
authorization must be redone.
"""
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from os import getenv
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from dotenv import load_dotenv

from .auth import StravaAuth

AUTHORIZE_URL = "https://www.strava.com/oauth/authorize"
DEFAULT_PORT = 53682
CALLBACK_PATH = "/callback"
SCOPES = "activity:read,activity:write"


class OAuthCatcher:
    """Runs the interactive OAuth code-catch and token-exchange flow."""

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        port: int = DEFAULT_PORT,
        env_path: Path | None = None,
        token_file: Path | None = None,
        timeout: float = 300.0,
    ) -> None:
        self.client_id = client_id
        self.client_secret = client_secret
        self.port = port
        self.env_path = env_path or Path.cwd() / ".env"
        self.token_file = token_file or Path.cwd() / ".strava_tokens.json"
        self.timeout = timeout
        self.code: str | None = None

    def run(self) -> int:
        """Run the full login flow. Returns a process exit code."""
        code = self._catch_code()
        if code is None:
            print("Timeout waiting for authorization code")
            return 1

        self._save_auth_code(code)
        print(f"Wrote AUTH_CODE to {self.env_path}")

        auth = StravaAuth(self.client_id, self.client_secret, code, token_file=self.token_file)
        try:
            auth.exchange_code()
        except Exception as e:
            resp = getattr(e, "response", None)
            if resp is not None:
                print(f"Token exchange failed: {e} | status={resp.status_code} body={resp.text}")
            else:
                print(f"Token exchange failed: {e}")
            return 1

        print(f"Login complete. Tokens saved to {self.token_file}; run `python main.py` to upload.")
        return 0

    def _catch_code(self) -> str | None:
        """Open the consent page and return the code delivered to the local callback."""
        catcher = self

        class CallbackHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                parsed = urlparse(self.path)
                if parsed.path != CALLBACK_PATH:
                    self.send_response(404)
                    self.end_headers()
                    return
                code = parse_qs(parsed.query).get("code", [None])[0]
                if not code:
                    self.send_response(400)
                    self.end_headers()
                    return
                catcher.code = code
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"Authorization code received. You can close this window.")

        server = HTTPServer(("127.0.0.1", self.port), CallbackHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()

        redirect_uri = f"http://localhost:{self.port}{CALLBACK_PATH}"
        auth_url = (
            f"{AUTHORIZE_URL}?client_id={self.client_id}&response_type=code"
            f"&redirect_uri={redirect_uri}&scope={SCOPES}&approval_prompt=auto"
        )
        print("Opening browser to authorize. If nothing opens, visit manually:")
        print(auth_url)
        try:
            webbrowser.open(auth_url)
        except webbrowser.Error:
            pass

        deadline = time.monotonic() + self.timeout
        try:
            while time.monotonic() < deadline and self.code is None:
                time.sleep(0.5)
        finally:
            server.shutdown()
            server.server_close()
        return self.code

    def _save_auth_code(self, code: str) -> None:
        """Set AUTH_CODE in .env, preserving the other lines."""
        lines = self.env_path.read_text(encoding="utf-8").splitlines() if self.env_path.exists() else []
        for i, line in enumerate(lines):
            if line.strip().startswith("AUTH_CODE="):
                lines[i] = f"AUTH_CODE={code}"
                break
        else:
            lines.append(f"AUTH_CODE={code}")
        self.env_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_login() -> int:
    """Entry for `python main.py login`: read creds from env, run the catcher."""
    load_dotenv(encoding="utf-8")
    client_id, client_secret = getenv("CLIENT_ID"), getenv("CLIENT_SECRET")
    if not (client_id and client_secret):
        print("CLIENT_ID and CLIENT_SECRET must be set in your environment or .env file.")
        return 2
    return OAuthCatcher(client_id, client_secret).run()
