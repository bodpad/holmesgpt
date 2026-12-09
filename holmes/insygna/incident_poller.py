"""Insygna packaging for HolmesGPT: watch GitHub for incident issues and investigate each one with HolmesGPT.

HolmesGPT itself is not changed. This file is the container's entrypoint (insygna.yaml runtime.entrypoint):

  * it starts HolmesGPT's HTTP server (python server.py) as a child process, listening on 127.0.0.1:5050 only;
  * every POLL_SECONDS it lists the OPEN issues labelled LABEL (default `incident`) in each repository of REPOS,
    and for each one not investigated yet asks the local server

        POST http://127.0.0.1:5050/api/chat  {"ask": "...", "conversation_id": "<repo>#<issue>"}

    and posts the answer's `analysis` as an issue comment beginning "## HolmesGPT investigation".
    One issue is one unit of work; each is logged as unit_started / unit_finished JSON lines.
  * a small HTTP server on PORT (the agent's app port) answers GET / (the last 50 units and the loop's state),
    GET /healthz (ready only when HolmesGPT answers /readyz) and GET /livez (this process is alive).

An issue counts as investigated when it has a comment from the token's own user starting with the marker, so a
restart does not investigate it again. A failed investigation is retried on the next polls, at most MAX_ATTEMPTS
times per process. If HolmesGPT's server exits, this process exits with it, so the container restarts.

Why polling: the platform puts an agent's public address behind single sign-on, so a GitHub webhook cannot reach
it; polling needs no inbound path, only a token that can read the issues and comment on them. Standard library only.
"""

import datetime as dt
import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

API = os.environ.get("GITHUB_API", "https://api.github.com").rstrip("/")
REPOS = [r.strip() for r in os.environ.get("REPOS", "").split(",") if r.strip()]
LABEL = os.environ.get("INCIDENT_LABEL", "incident")
POLL_SECONDS = max(15, int(os.environ.get("POLL_SECONDS", "60")))
RUN_TIMEOUT = int(os.environ.get("RUN_TIMEOUT_SECONDS", "900"))
MAX_ATTEMPTS = int(os.environ.get("MAX_ATTEMPTS", "3"))
PORT = int(os.environ.get("PORT", "8080"))
HOLMES_HOST = "127.0.0.1"
HOLMES_PORT = int(os.environ.get("HOLMES_PORT", "5050"))
HOLMES_URL = f"http://{HOLMES_HOST}:{HOLMES_PORT}"
MARKER = "## HolmesGPT investigation"
MAX_COMMENT = 60000  # GitHub refuses a comment over 65,536 characters

state = {
    "started_at": None,
    "repos": REPOS,
    "label": LABEL,
    "holmes_ready": False,
    "last_poll_at": None,
    "last_poll_error": None,
    "running": None,
    "units": [],  # the last 50 units, newest last
}
done = set()      # "<repo>#<issue>" already investigated
attempts = {}     # "<repo>#<issue>" -> failed attempts in this process
lock = threading.Lock()
holmes_proc = None


def now():
    return dt.datetime.now(dt.UTC).isoformat().replace("+00:00", "Z")


def log(event, **fields):
    print(json.dumps({"ts": now(), "event": event, **fields}), flush=True)


def http(method, url, body=None, headers=None, timeout=30):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    if data is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode()
        return (json.loads(raw) if raw else None), resp.headers


def gh(method, path, body=None):
    url = path if path.startswith("http") else API + path
    return http(method, url, body, headers={
        "Authorization": f"Bearer {os.environ.get('GITHUB_TOKEN', '')}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "insygna-holmesgpt-poller",
    })


def gh_all(path):
    items, url = [], path
    while url:
        page, headers = gh("GET", url)
        items.extend(page)
        url = None
        for part in (headers.get("Link") or "").split(","):
            if 'rel="next"' in part:
                url = part[part.find("<") + 1:part.find(">")]
    return items


def investigated(login, repo, number):
    for c in gh_all(f"/repos/{repo}/issues/{number}/comments?per_page=100"):
        if (c.get("user") or {}).get("login") == login and (c.get("body") or "").lstrip().startswith(MARKER):
            return True
    return False


def ask_for(repo, issue):
    return (f"Investigate the incident reported in GitHub issue #{issue['number']} of the repository {repo} "
            f"(title: \"{issue.get('title', '')}\"). Use the github tools with owner \"{repo.split('/')[0]}\" and "
            f"repo \"{repo.split('/')[1]}\": read the issue and its comments, the recent commits and their diffs, "
            f"the relevant files and the GitHub Actions runs. Find the root cause, give the evidence for it and "
            f"say how to fix it.")


def investigate(repo, issue):
    key = f"{repo}#{issue['number']}"
    unit = {"repo": repo, "issue": issue["number"], "title": issue.get("title"), "issue_url": issue["html_url"],
            "started_at": now()}
    with lock:
        state["running"] = unit
    log("unit_started", **unit)
    t0 = time.monotonic()
    try:
        answer, _ = http("POST", f"{HOLMES_URL}/api/chat",
                         {"ask": ask_for(repo, issue), "conversation_id": key}, timeout=RUN_TIMEOUT)
        analysis = (answer or {}).get("analysis") or ""
        if not analysis.strip():
            raise RuntimeError("HolmesGPT answered with no analysis")
        unit["tool_calls"] = len((answer or {}).get("tool_calls") or [])
        body = f"{MARKER}\n\n{analysis}"
        if len(body) > MAX_COMMENT:
            body = body[:MAX_COMMENT] + "\n\n_(truncated)_"
        comment, _ = gh("POST", f"/repos/{repo}/issues/{issue['number']}/comments", {"body": body})
        unit["comment_url"] = (comment or {}).get("html_url")
        unit["status"] = "ok"
        done.add(key)
    except urllib.error.HTTPError as e:
        unit["status"] = "failed"
        unit["error"] = f"HTTP {e.code} from {e.url}: {e.read().decode(errors='replace')[:500]}"
    except Exception as e:  # the unit failed; the loop goes on
        unit["status"] = "failed"
        unit["error"] = str(e)[:500]
    if unit["status"] != "ok":
        attempts[key] = attempts.get(key, 0) + 1
        unit["attempt"] = attempts[key]
    unit["finished_at"] = now()
    unit["seconds"] = round(time.monotonic() - t0, 1)
    log("unit_finished", **unit)
    with lock:
        state["running"] = None
        state["units"] = (state["units"] + [unit])[-50:]


def poll(login):
    for repo in REPOS:
        for issue in gh_all(f"/repos/{repo}/issues?state=open&labels={LABEL}&per_page=100"):
            if "pull_request" in issue:
                continue
            key = f"{repo}#{issue['number']}"
            if key in done or attempts.get(key, 0) >= MAX_ATTEMPTS:
                continue
            if investigated(login, repo, issue["number"]):
                done.add(key)
                log("skipped_already_investigated", repo=repo, issue=issue["number"])
                continue
            investigate(repo, issue)


def holmes_ready():
    try:
        http("GET", f"{HOLMES_URL}/readyz", timeout=5)
        return True
    except Exception:
        return False


def loop():
    login = None
    while True:
        try:
            if not os.environ.get("GITHUB_TOKEN"):
                raise RuntimeError("GITHUB_TOKEN is not set")
            if not REPOS:
                raise RuntimeError("REPOS is empty")
            if not holmes_ready():
                raise RuntimeError("HolmesGPT is not ready yet")
            if login is None:
                login = gh("GET", "/user")[0]["login"]
                log("github_user", login=login)
            poll(login)
            with lock:
                state["last_poll_at"], state["last_poll_error"] = now(), None
        except Exception as e:  # keep polling whatever went wrong; the error is on / and in the log
            with lock:
                state["last_poll_at"], state["last_poll_error"] = now(), str(e)
            log("poll_failed", error=str(e))
        time.sleep(POLL_SECONDS)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/livez":
            body, code, ctype = b"ok", 200, "text/plain"
        elif self.path == "/healthz":
            ready = holmes_ready()
            with lock:
                state["holmes_ready"] = ready
            body, code, ctype = (b"ok", 200, "text/plain") if ready else (b"HolmesGPT is not ready", 503, "text/plain")
        elif self.path in ("/", "/status"):
            with lock:
                body, code, ctype = json.dumps(state, indent=2).encode(), 200, "application/json"
        else:
            body, code, ctype = b"not found", 404, "text/plain"
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def watch_holmes():
    code = holmes_proc.wait()
    log("holmes_exited", exit_code=code)
    os._exit(1 if code == 0 else code)


def stop(signum, _frame):
    if holmes_proc and holmes_proc.poll() is None:
        holmes_proc.send_signal(signum)
        try:
            holmes_proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            holmes_proc.kill()
    os._exit(0)


def main():
    global holmes_proc
    model = os.environ.get("MODEL") or os.environ.get("LLM_MODEL") or "claude-haiku-4-5"
    if "/" not in model:
        model = "anthropic/" + model
    env = dict(os.environ, HOLMES_HOST=HOLMES_HOST, HOLMES_PORT=str(HOLMES_PORT), MODEL=model)
    holmes_proc = subprocess.Popen([sys.executable, "server.py"], cwd="/app", env=env)
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    threading.Thread(target=watch_holmes, daemon=True).start()
    state["started_at"] = now()
    log("started", repos=REPOS, label=LABEL, poll_seconds=POLL_SECONDS, holmes=HOLMES_URL, port=PORT)
    threading.Thread(target=loop, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
