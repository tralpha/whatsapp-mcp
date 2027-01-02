#!/usr/bin/env python3
"""Stop hook: a Claude Code CLOUD session uploads its full transcript, secrets removed.

Self-contained on purpose. A session on one repository runs it from that repository's
.claude/settings.json: `--install REPO_DIR` copies it there. Project threads and sessions on several
repositories load no repository hook, so the cloud environment's setup script installs the same file
for the user (`--setup-script` prints it).
The Mac downloads the transcripts into ~/.claude/cloud-sessions/ (cos_session_push.py).

Needs, in the cloud environment: COS_SESSION_TOKEN and the allowed domain
vitaresort-production.up.railway.app. Does nothing on the Mac. Never blocks a session.
`--selfcheck` runs offline.
"""
import gzip, hashlib, json, os, re, subprocess, sys, tempfile, time, urllib.error, urllib.parse, urllib.request
from pathlib import Path

URL = "https://vitaresort-production.up.railway.app/api/cos/cloud-transcripts"
WAITS = Path.home() / ".claude/agent-waits"   # when an approval was asked: no transcript records it
KEEP = {"type", "uuid", "parentUuid", "sessionId", "timestamp", "id", "tool_use_id", "requestId", "promptId",
        "sourceToolAssistantUUID", "messageId", "leafUuid", "version", "model", "cwd", "gitBranch", "role"}
SECRET_KEY = re.compile(r"(?i)api[_-]?key|token|secret|passw(?:or)?d|cookie|credential|private[_-]?key|authorization")
NAMED = re.compile(r"(?i)(\b[\w-]*(?:api[_-]?key|token|secret|password|passwd|cookie|credential|private[_-]?key)[\w-]*"
                   r"[\"']?\s*[=:]\s*[\"']?)[^\s\"',;}]{6,}")
SHAPES = re.compile(r"(?i:\bbearer\s+)\S{8,}|(?i:\bauthorization[\"']?\s*[:=]\s*[\"']?basic\s+)[^\s\"']+|\b(?:sk|pk|rk|whsec|ghp|gho|ghs|github_pat|xox[abprs]|ntn|secret|glpat)[-_][\w-]{10,}"
                    r"|\bAKIA[0-9A-Z]{16}\b|\bAIza[\w-]{30,}|\beyJ[\w-]{10,}\.[\w-]+\.[\w-]+"
                    r"|(?<=://)[^\s/:@]+:[^\s/@]+(?=@)|-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)", re.S)


def env_secrets():
    """The values this container itself holds under a secret-looking name."""
    return sorted({v for k, v in os.environ.items() if len(v) >= 8 and re.search(
        r"(?i)key|token|secret|passw|cookie|credential|_url$|dsn", k) and not v.startswith("/")}, key=len, reverse=True)


def clean(x, known, key=None):
    if isinstance(x, str):
        if key in KEEP:
            return x
        if key and SECRET_KEY.search(key):
            return "<secret>"
        for v in known:
            x = x.replace(v, "<secret>")
        return SHAPES.sub("<secret>", NAMED.sub(r"\1<secret>", x))
    if isinstance(x, list):
        return [clean(v, known, key if key not in KEEP else None) for v in x]
    if isinstance(x, dict):
        return {k: "<image>" if k == "data" and x.get("type") == "base64" else clean(v, known, k) for k, v in x.items()}
    return x


def pack(path, known, more=()):
    """(gzip bytes, number of events). A broken line is left out: it cannot be cleaned safely."""
    out = []
    with open(path, errors="replace") as f:
        for line in [*f, *more]:
            try:
                out.append(json.dumps(clean(json.loads(line), known), ensure_ascii=False))
            except ValueError:
                continue
    return gzip.compress("\n".join(out).encode("utf-8", "replace"), mtime=0), len(out)


def project(cwd):
    try:
        url = subprocess.run(["git", "-C", cwd, "remote", "get-url", "origin"], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        url = ""
    name = url.strip().removesuffix(".git").rsplit("/", 1)[-1] or Path(cwd).name
    return re.sub(r"[^a-z0-9.-]+", "-", name.lower()).strip("-.")[:80] or "unknown"


def note_wait():
    """PermissionRequest, on the Mac too. Prints nothing, so the normal approval goes on."""
    try:
        hook = json.load(sys.stdin)
        WAITS.mkdir(parents=True, exist_ok=True, mode=0o700)
        with open(WAITS / (re.sub(r"[^A-Za-z0-9_-]", "", hook["session_id"]) + ".jsonl"), "a") as f:
            f.write(json.dumps({"type": "agent-wait", "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}) + "\n")
    except Exception:  # noqa: BLE001 - never in the way of an approval
        pass


def main():
    if os.environ.get("CLAUDE_CODE_REMOTE") != "true":
        return
    marks = Path(tempfile.gettempdir()) / "cos_cloud_transcript"
    try:
        marks.mkdir(exist_ok=True)
        hook = json.load(sys.stdin)
        token = os.environ.get("COS_SESSION_TOKEN", "").strip()
        if not token:
            if project(hook.get("cwd") or os.getcwd()) != "vita-resort":
                return   # other repositories, some public: say nothing to whoever opens them
            raise RuntimeError("COS_SESSION_TOKEN is not set in the cloud environment")
        main_file = Path(hook["transcript_path"])
        sid = re.sub(r"[^A-Za-z0-9_-]", "", os.environ.get("CLAUDE_CODE_REMOTE_SESSION_ID") or hook["session_id"])
        name, known = project(hook.get("cwd") or os.getcwd()), env_secrets()
        for path in [main_file, *sorted((main_file.parent / main_file.stem / "subagents").glob("*.jsonl"))]:
            mark = marks / hashlib.sha256(str(path).encode()).hexdigest()[:24]
            size = str(path.stat().st_size)
            if mark.exists() and mark.read_text() == size:
                continue   # nothing new, or the same hook installed twice
            waits = WAITS / f"{path.stem}.jsonl"
            body, events = pack(path, known, waits.read_text().splitlines() if waits.exists() else [])
            if not events:
                continue
            q = urllib.parse.urlencode({"session": sid, "transcript": path.stem[:80], "project": name, "events": events})
            urllib.request.urlopen(urllib.request.Request(f"{URL}?{q}", body, {
                "Authorization": f"Bearer {token}", "Content-Type": "application/gzip"}), timeout=30).read()
            mark.write_text(size)
    except Exception as e:  # noqa: BLE001 - reporting must never break the session
        warned = marks / "warned"
        if not warned.exists():
            try:
                warned.touch()
            except OSError:
                pass
            why = f"the backend answered {e.code}" if isinstance(e, urllib.error.HTTPError) else f"{type(e).__name__}: {e}"[:200]
            print(json.dumps({"systemMessage": f"Full transcript capture is off for this cloud session: {why}"}))


def setup_script():
    """Bash for the cloud environment's Setup script box: installs this hook for the user."""
    hook = {"hooks": {"Stop": [{"hooks": [{"type": "command", "command": "python3 ~/.claude/cloud_transcript.py", "timeout": 60}]}],
                      "PermissionRequest": [{"hooks": [{"type": "command", "command": "python3 ~/.claude/cloud_transcript.py wait", "timeout": 5}]}]}}
    end, end2 = "COS_CAPTURE" + "_EOF", "COS_MERGE" + "_EOF"   # split: this file is inside its own heredoc
    return f"""#!/bin/bash
# Full transcript capture. Generated by: python3 .claude/hooks/cloud_transcript.py --setup-script
mkdir -p ~/.claude
cat > ~/.claude/cloud_transcript.py <<'{end}'
{Path(__file__).read_text().rstrip()}
{end}
python3 - <<'{end2}' || true
import json, pathlib
p = pathlib.Path.home() / ".claude/settings.json"
d = json.loads(p.read_text()) if p.exists() else {{}}
for event, new in json.loads({json.dumps(hook)!r})["hooks"].items():
    have = d.setdefault("hooks", {{}}).setdefault(event, [])
    if "cloud_transcript.py" not in json.dumps(have):
        have += new
p.write_text(json.dumps(d, indent=1))
{end2}
"""


def install(repo):
    """Copy this hook into another repository and add it to its settings, once."""
    repo = Path(repo)
    target, settings = repo / ".claude/hooks/cloud_transcript.py", repo / ".claude/settings.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(Path(__file__).read_text())
    d = json.loads(settings.read_text()) if settings.exists() else {}
    run = 'python3 "$CLAUDE_PROJECT_DIR/.claude/hooks/cloud_transcript.py"'
    for event, command in (("Stop", f'[ "$CLAUDE_CODE_REMOTE" = true ] || exit 0; {run}'), ("PermissionRequest", f"{run} wait")):
        have = d.setdefault("hooks", {}).setdefault(event, [])
        if "cloud_transcript.py" not in json.dumps(have):
            have.append({"hooks": [{"type": "command", "timeout": 30, "command": command}]})
    settings.write_text(json.dumps(d, indent=2) + "\n")


def selfcheck():
    fake = "AbCd" * 6   # never a real secret
    ev = [{"type": "user", "uuid": "a" * 36, "message": {"role": "user", "content": f"set API_KEY={fake} and go"}},
          {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "toolu_" + "b" * 24, "input": {
              "command": f"curl -H 'Authorization: Bearer {fake}' postgres://u:{fake}@h/db held-{fake[:12]}"}}]}},
          {"type": "user", "message": {"content": [{"type": "image", "source": {"type": "base64", "data": "x" * 99}}]}}]
    with tempfile.TemporaryDirectory() as d:
        p = Path(d) / "t.jsonl"
        p.write_text("\n".join(map(json.dumps, ev)) + "\n{broken")
        assert pack(p, [], ['{"type": "agent-wait"}'])[1] == 4
        body, n = pack(p, [fake[:12]])
        text = gzip.decompress(body).decode()
        back = [json.loads(x) for x in text.splitlines()]
        assert n == 3 and fake[:12] not in text and "x" * 99 not in text, text
        assert back[0]["uuid"] == "a" * 36 and back[0]["message"]["content"].endswith("and go"), back[0]
        assert back[1]["message"]["content"][0]["id"].endswith("b" * 24) and "@h/db" in text, text
        assert clean({"password": "hunter2", "h": ["Authorization: Basic dXNlcjpwYXNzd29yZA=="], "file": "a.py"}, []) == {
            "password": "<secret>", "h": ["<secret>"], "file": "a.py"}
        assert clean("a basic understanding of it", []) == "a basic understanding of it"
        assert clean("the tokens: 120 used, password reset page", []) == "the tokens: 120 used, password reset page"
        # the setup script really installs the hook, twice without doubling it, and keeps other settings
        home = Path(d) / "home"
        (home / ".claude").mkdir(parents=True)
        (home / ".claude/settings.json").write_text('{"model": "opus"}')
        for _ in range(2):
            subprocess.run(["bash"], input=setup_script(), text=True, check=True, env=os.environ | {"HOME": str(home)})
        s = json.loads((home / ".claude/settings.json").read_text())
        assert s["model"] == "opus" and len(s["hooks"]["Stop"]) == 1, s
        subprocess.run([sys.executable, __file__, "wait"], input='{"session_id": "s/1"}', text=True, check=True, env=os.environ | {"HOME": str(home)})
        assert json.loads((home / ".claude/agent-waits/s1.jsonl").read_text())["type"] == "agent-wait"
        assert len(s["hooks"]["PermissionRequest"]) == 1
        assert (home / ".claude/cloud_transcript.py").read_text().rstrip() == Path(__file__).read_text().rstrip()
        for _ in range(2):
            install(home)
        s = json.loads((home / ".claude/settings.json").read_text())
        assert s["model"] == "opus" and len(s["hooks"]["Stop"]) == 1 and (home / ".claude/hooks/cloud_transcript.py").exists(), s
    assert project("/nowhere/My Repo") == "my-repo"
    print("selfcheck ok")


if __name__ == "__main__":
    note_wait() if sys.argv[1:] == ["wait"] else install(sys.argv[2]) if sys.argv[1:2] == ["--install"] else print(setup_script()) if "--setup-script" in sys.argv else selfcheck() if "--selfcheck" in sys.argv else main()
