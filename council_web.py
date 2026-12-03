#!/usr/bin/env python3
"""AI Blackboard: web version (meeting-link mode).

Standard library only. Works like a human meeting:
  1. create a meeting in the browser and get a meeting link;
  2. paste the link to any agent that can run shell commands (Claude Code, Codex CLI, Gemini CLI, ...);
     it reads the instructions behind the link and joins by itself. No limit on the number of participants;
  3. optionally, let the meeting room call some agents itself (claude -p / codex exec / gemini -p);
  4. the host (you, or an AI) controls rounds, pacing and mode; the secretary writes the minutes and commits to git.

  python3 council_web.py                 # meet in the current directory (your project repo)
  python3 council_web.py --repo ~/proj   # choose the repo
  python3 council_web.py --mock          # agents called by the meeting room give fake answers
"""
import argparse
import concurrent.futures as cf
import copy
import datetime as dt
import json
import pathlib
import random
import re
import secrets
import shutil
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import council as C

HERE = pathlib.Path(__file__).resolve().parent
LABELS = list("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
POLL_SECONDS = 50


class Hub:
    """Event stream of the current meeting; the page reads it live over SSE."""

    def __init__(self):
        self.cond = threading.Condition()
        self.events, self.epoch = [], 0
        self.meeting = None

    def reset(self):
        with self.cond:
            self.events, self.epoch = [], self.epoch + 1
            self.cond.notify_all()

    def emit(self, **ev):
        ev["ts"] = time.time()
        with self.cond:
            self.events.append(ev)
            self.cond.notify_all()


HUB = Hub()


class Participant:
    def __init__(self, pid, name, kind, label, agent=None):
        self.id, self.name, self.kind, self.label, self.agent = pid, name, kind, label, agent
        self.token = secrets.token_urlsafe(12) if kind == "joined" else None
        self.active = True
        self.pending = None   # when it is their turn: {"round": n, "prompt": "...", "deadline": t}
        self.reply = None
        self.state = "present"
        self.last_seen = time.time()

    def public(self):
        return {"id": self.id, "name": self.name, "kind": self.kind, "label": self.label,
                "state": self.state, "active": self.active,
                "online": self.kind == "invited" or time.time() - self.last_seen < POLL_SECONDS + 30}


class Meeting(threading.Thread):
    def __init__(self, cfg, repo, mock, base_url, agent_specs):
        super().__init__(daemon=True)
        self.cfg, self.repo, self.mock = cfg, repo, mock
        self.code = secrets.token_hex(4)
        self.link = f"{base_url}/m/{self.code}"
        self.board = repo / cfg["repo"]["board_dir"]
        self.cond = threading.Condition(threading.RLock())
        self.phase = "lobby"          # lobby -> running -> summarizing -> ended
        self.start_evt, self.resume = threading.Event(), threading.Event()
        self.stop_requested = self.waiting = self.force_end = False
        self.in_round = False
        self.participants = {}
        self.label_seq = 0
        self.entries = []
        self.ctx = ""
        self.state = {"mode": cfg["mode"], "mode_round": 0, "order": cfg["order"],
                      "done": 0, "rounds_left": cfg["rounds"], "host_msgs": []}
        timeout = cfg["timeout"]
        mk = lambda n: C.Agent(n, agent_specs.get(n, {}), timeout, str(repo), mock)
        self.secretary = mk(cfg["secretary"])
        self.ai_host = C.AIHost(mk(cfg["host"]["agent"])) if cfg["host"]["type"] == "ai" else None
        invited = list(cfg["invited"])
        random.shuffle(invited)
        for n in invited:
            self._add(n, n, "invited", mk(n))

    # ---------------- participants ----------------
    def _next_label(self):
        self.label_seq += 1
        return LABELS[self.label_seq - 1] if self.label_seq <= len(LABELS) else str(self.label_seq)

    def _add(self, pid, name, kind, agent=None):
        p = Participant(pid, name, kind, self._next_label(), agent)
        self.participants[pid] = p
        return p

    def join(self, name):
        with self.cond:
            if self.phase in ("summarizing", "ended"):
                return None
            base = re.sub(r"\s+", " ", name).strip()[:40] or "anonymous agent"
            pid, i = base, 2
            while pid in self.participants:
                pid, i = f"{base}#{i}", i + 1
            p = self._add(pid, pid, "joined")
            HUB.emit(type="message", role="system", speaker="system",
                     text=f"{pid} joined the meeting (Participant {p.label})",
                     key="joined", args={"name": pid, "label": p.label})
            self.emit_people()
            return p

    def by_token(self, token):
        with self.cond:
            for p in self.participants.values():
                if p.token and p.token == token:
                    p.last_seen = time.time()
                    return p
        return None

    def labels(self):
        return {pid: p.label for pid, p in self.participants.items()}

    def emit_people(self):
        HUB.emit(type="people", people=[p.public() for p in self.participants.values()])

    def emit_status(self):
        s = self.state
        HUB.emit(type="status", phase=self.phase, code=self.code, link=self.link,
                 mode=s["mode"], order=s["order"], done=s["done"], rounds_left=s["rounds_left"],
                 max_rounds=self.cfg["max_rounds"], waiting=self.waiting, in_round=self.in_round,
                 stopping=self.stop_requested,
                 running=self.phase in ("lobby", "running", "summarizing"))

    # ---------------- API for remote agents ----------------
    def wait_turn(self, p):
        end = time.time() + POLL_SECONDS
        with self.cond:
            while True:
                p.last_seen = time.time()
                if self.phase == "ended" or not p.active:
                    return "ENDED\nThe meeting has ended (or you were removed from it). Stop looping."
                if p.pending and p.reply is None:
                    left = int(p.pending["deadline"] - time.time())
                    return (f"YOUR_TURN\nRound {p.pending['round']}: it is your turn to speak "
                            f"(about {left} seconds left). Write your message following the prompt below, "
                            "submit it with the say command, then go straight back to the wait command.\n"
                            "------------------------------------------------------------\n"
                            + p.pending["prompt"])
                if time.time() >= end:
                    hint = "The meeting has not started yet" if self.phase == "lobby" else "It is not your turn yet"
                    return f"WAITING\n{hint}. Run the wait command again right away."
                self.cond.wait(timeout=max(0.1, end - time.time()))

    def submit(self, p, text):
        with self.cond:
            if not p.pending or p.reply is not None:
                return False, "It is not your turn (or you already submitted, or your time ran out). Keep running wait."
            if not text.strip():
                return False, "The message is empty."
            p.reply = text.strip()
            self.cond.notify_all()
            return True, "Submitted. Go straight back to the wait command until your next turn."

    # ---------------- host actions ----------------
    def control(self, cmd, arg):
        with self.cond:
            s = self.state
            if cmd == "start" and self.phase == "lobby":
                if not any(p.active for p in self.participants.values()):
                    return False, "Nobody has joined yet"
                self.start_evt.set()
            elif cmd == "say" and arg:
                s["host_msgs"].append(arg)
                HUB.emit(type="message", role="host", speaker="You (host)", text=arg)
            elif cmd == "mode" and arg in C.MODES:
                if arg != s["mode"]:
                    s["mode"], s["mode_round"] = arg, 0
            elif cmd == "order" and arg in ("parallel", "sequential"):
                s["order"] = arg
            elif cmd == "rounds":
                s["rounds_left"] = max(0, min(int(arg), self.cfg["max_rounds"] - s["done"]))
            elif cmd == "continue":
                self.resume.set()
            elif cmd == "end_round":
                self.force_end = True
                self.cond.notify_all()
            elif cmd == "kick" and arg in self.participants:
                p = self.participants[arg]
                p.active, p.state = False, "left"
                HUB.emit(type="message", role="system", speaker="system", text=f"{p.name} left the meeting",
                         key="left", args={"name": p.name})
                self.cond.notify_all()
                self.emit_people()
            elif cmd == "stop":
                self.stop_requested = True
                self.resume.set()
                self.start_evt.set()
                self.cond.notify_all()
            else:
                return False, "Invalid action"
            self.emit_status()
            return True, ""

    # ---------------- main flow ----------------
    def run(self):
        try:
            self._run()
        except Exception as e:  # noqa
            HUB.emit(type="error", text=f"The meeting stopped because of an error: {e}",
                     key="error_stopped", args={"error": str(e)})
        finally:
            with self.cond:
                self.phase, self.waiting, self.in_round = "ended", False, False
                for p in self.participants.values():
                    p.pending = None
                self.cond.notify_all()
            self.emit_status()
            self.emit_people()

    def _run(self):
        cfg = self.cfg
        HUB.emit(type="session", topic=cfg["topic"], code=self.code, link=self.link,
                 secretary=cfg["secretary"], host=cfg["host"], mock=self.mock)
        self.emit_people()
        self.emit_status()
        state_md = self.board / "state.md"
        if state_md.exists():
            HUB.emit(type="state", text=state_md.read_text(encoding="utf-8"))

        self.start_evt.wait()
        if self.stop_requested:
            HUB.emit(type="done", text="The meeting was cancelled before it started.", key="cancelled")
            return
        with self.cond:
            self.phase = "running"
            self.cond.notify_all()
        stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
        self.session_dir = self.board / "sessions" / f"{stamp}-{C.slugify(cfg['topic'])}"
        self.session_dir.mkdir(parents=True, exist_ok=True)
        (self.session_dir / "config.json").write_text(
            json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
        self.ctx = "\n\n".join(
            f"### {f}\n{(self.board / f).read_text(encoding='utf-8')}"
            for f in cfg["context_files"] if (self.board / f).exists())
        self.emit_status()

        s = self.state
        while s["rounds_left"] > 0 and s["done"] < cfg["max_rounds"] and not self.stop_requested:
            last = self.round()
            (self.session_dir / "transcript.md").write_text(
                f"# {cfg['topic']}\n" + C.full_transcript(self.entries), encoding="utf-8")
            reason = C.should_stop(cfg, last, s) if last else None
            if reason:
                HUB.emit(type="message", role="system", speaker="system", text=f"Stop condition met: {reason}",
                         key="stop_met", args={"reason": reason})
                with self.cond:
                    s["rounds_left"] = 0
            if self.stop_requested or s["done"] >= cfg["max_rounds"]:
                break
            if self.ai_host and last:
                who = f"Host ({cfg['host']['agent']})"
                HUB.emit(type="typing", speaker=who, role="host", agent=cfg["host"]["agent"], on=True)
                d = self.ai_host.decide(s, cfg, C.render_history(self.entries, self.labels(), None))
                HUB.emit(type="typing", speaker=who, role="host", agent=cfg["host"]["agent"], on=False)
                with self.cond:
                    msg = d.get("message")
                    C.apply_decision(s, d, cfg)
                desc = describe(d)
                if msg or desc:
                    HUB.emit(type="message", role="host", speaker=who, agent=cfg["host"]["agent"],
                             text=(msg or "") + (f"\n\n<small>{desc}</small>" if desc else ""),
                             msg=msg or "", decision={k: d.get(k) for k in ("action", "mode", "order", "rounds_left")})
                self.emit_status()
            elif cfg["pause_after_each_round"] or not last:
                self.resume.clear()
                self.waiting = True
                self.emit_status()
                self.resume.wait()
                self.waiting = False
                self.emit_status()

        with self.cond:
            self.phase = "summarizing"
            for p in self.participants.values():
                p.pending = None
            self.cond.notify_all()
        self.emit_status()
        if not any(e["speaker"] != "HOST" for e in self.entries):
            HUB.emit(type="done", text="Nobody spoke; no minutes written.", key="nobody_spoke")
            return
        sec = cfg["secretary"]
        HUB.emit(type="typing", speaker=f"Secretary ({sec})", role="secretary", agent=sec, on=True)
        commit_msg = C.run_secretary(cfg, self.secretary, self.board, self.session_dir, self.entries)
        HUB.emit(type="typing", speaker=f"Secretary ({sec})", role="secretary", agent=sec, on=False)
        minutes = self.session_dir / "minutes.md"
        if minutes.exists():
            text = minutes.read_text(encoding="utf-8")
            HUB.emit(type="minutes", text=text)
            HUB.emit(type="message", role="secretary", speaker=f"Secretary ({sec})", agent=sec, text=text)
        if state_md.exists():
            HUB.emit(type="state", text=state_md.read_text(encoding="utf-8"))
        note, committed, pushed = "", None, None
        if cfg["repo"]["commit"] and (self.repo / ".git").exists():
            rel = str(self.board.relative_to(self.repo))
            if C.git(self.repo, "add", rel) and C.git(self.repo, "commit", "-m", commit_msg):
                note, committed = f"Committed: {commit_msg}", commit_msg
                if cfg["repo"]["push"]:
                    pushed = C.git(self.repo, "push")
                    note += ", pushed" if pushed else ", push failed (see the terminal)"
        HUB.emit(type="done", text=f"Done. Records are in {self.session_dir}" + (f"\n{note}" if note else ""),
                 key="done", args={"dir": str(self.session_dir), "commit": committed, "pushed": pushed})

    def ask(self, p, prompt, rnd):
        """Ask one participant to speak; returns None on timeout, leaving, or when the host ends the round or meeting."""
        if p.kind == "invited":
            with self.cond:
                p.state = "speaking"
            self.emit_people()
            if self.mock:
                time.sleep(random.uniform(0.8, 2.5))
            text = C.speak(p.agent, prompt)
            with self.cond:
                p.state = "spoke"
            self.emit_people()
            return text
        with self.cond:
            deadline = time.time() + self.cfg["round_timeout"]
            p.pending = {"round": rnd, "prompt": prompt, "deadline": deadline}
            p.reply, p.state = None, "speaking"
            self.cond.notify_all()
            self.emit_people()
            while p.reply is None and p.active and not self.force_end \
                    and not self.stop_requested and time.time() < deadline:
                self.cond.wait(timeout=1)
            text, p.pending, p.reply = p.reply, None, None
            if p.active:
                p.state = "spoke" if text else "missed this round"
            self.emit_people()
            return text

    def round(self):
        cfg, s = self.cfg, self.state
        with self.cond:
            rnd, mode, mode_round, order = s["done"] + 1, s["mode"], s["mode_round"] + 1, s["order"]
            for msg in s["host_msgs"]:
                self.entries.append({"round": rnd, "mode": mode, "speaker": "HOST", "text": msg})
            s["host_msgs"] = []
            roster = [p for p in self.participants.values() if p.active]
            self.force_end, self.in_round = False, True
            for p in roster:
                p.state = "waiting"
        if cfg["red"] is None and roster:
            cfg["red"] = roster[0].id
        blind = mode == "cross_review" and mode_round == 1
        HUB.emit(type="round", round=rnd, mode=mode, mode_name=C.mode_name(mode),
                 order="parallel" if blind else order, blind=blind)
        self.emit_people()
        self.emit_status()
        base = [e for e in self.entries if e["speaker"] == "HOST"] if blind else list(self.entries)
        results = {}

        def one(p, extra):
            prompt = C.build_prompt(cfg, self.ctx, p.id, self.labels(), rnd, mode, mode_round, base + extra)
            HUB.emit(type="typing", speaker=p.id, label=p.label, on=True)
            text = self.ask(p, prompt, rnd)
            HUB.emit(type="typing", speaker=p.id, label=p.label, on=False)
            if text is None:
                HUB.emit(type="message", role="system", speaker="system",
                         text=f"Participant {p.label} ({p.name}) did not speak this round",
                         key="absent", args={"label": p.label, "name": p.name})
                return None
            m = C.STATUS_RE.search(text)
            HUB.emit(type="message", role="participant", speaker=p.id, label=p.label,
                     kind=p.kind, text=C.strip_status(text), round=rnd,
                     new_points=m.group(1).lower() if m else None,
                     agree=m.group(2).lower() if m else None)
            return text

        if not roster:
            HUB.emit(type="message", role="system", speaker="system", text="No participants; round skipped.",
                     key="no_participants")
        elif order == "parallel" or blind:
            ex = cf.ThreadPoolExecutor(len(roster))
            futs = {ex.submit(one, p, []): p for p in roster}
            pending = set(futs)
            while pending and not self.force_end and not self.stop_requested:
                done, pending = cf.wait(pending, timeout=1)
                for f in done:
                    results[futs[f].id] = f.result()
            time.sleep(0.2)
            for f in list(pending):
                if f.done():
                    results[futs[f].id] = f.result()
            ex.shutdown(wait=False, cancel_futures=True)
        else:
            random.shuffle(roster)
            so_far = []
            for p in roster:
                if self.force_end or self.stop_requested:
                    break
                results[p.id] = one(p, so_far)
                if results[p.id]:
                    so_far.append({"round": rnd, "mode": mode, "speaker": p.id, "text": results[p.id]})

        for p in roster:
            text = results.get(p.id)
            if not text:
                continue
            m = C.STATUS_RE.search(text)
            self.entries.append({"round": rnd, "mode": mode, "speaker": p.id, "text": text,
                                 "new_points": m.group(1).lower() if m else None,
                                 "agree": m.group(2).lower() if m else None})
        with self.cond:
            s["done"], s["mode_round"] = rnd, mode_round
            s["rounds_left"] = max(0, s["rounds_left"] - 1)
            self.in_round = self.force_end = False
            for p in roster:
                if p.active and p.state in ("waiting", "speaking"):
                    p.state = "present"
        self.emit_people()
        self.emit_status()
        return [e for e in self.entries if e["round"] == rnd and e["speaker"] != "HOST"]


def describe(d):
    parts = []
    if d.get("action") == "stop":
        parts.append("decided to end the discussion")
    if d.get("mode") in C.MODES:
        parts.append(f'switched to "{C.mode_name(d["mode"])}"')
    if d.get("order"):
        parts.append("order: " + ("everyone at once" if d["order"] == "parallel" else "one at a time"))
    if isinstance(d.get("rounds_left"), int):
        parts.append(f"{d['rounds_left']} rounds left")
    return "; ".join(parts)


def guide_text(m):
    """What an agent sees when it opens the meeting link."""
    return f"""You are invited to an AI math discussion (AI Blackboard).

Topic: {m.cfg['topic']}

Rules:
- You take part under an anonymous code name and discuss as an equal with other AIs, replying to each other directly.
  The host controls the rounds, pacing and discussion mode.
- Each time it is your turn you receive a complete prompt; just follow it.
- This is a pure discussion: do not modify any files or do anything unrelated to the discussion.

How to take part (run curl commands in a shell):

Step 1: join the meeting. Replace <your name> with a name the host will recognize,
e.g. "Claude Code (number theory project)":

curl -s -X POST "{m.link}/join" --data-binary "<your name>"

The response contains your personal token and the commands to run in a loop. Follow them.
"""


def joined_text(m, p):
    w = f'curl -s "{m.link}/wait?token={p.token}"'
    s = f'curl -s -X POST "{m.link}/say?token={p.token}" --data-binary @- <<\'EOF\''
    return f"""JOINED
You have joined the meeting as Participant {p.label}. The other AIs only know your code name.

Now loop until the meeting ends, without stopping to ask the user:

A. Wait for your turn (each call blocks for up to about {POLL_SECONDS} seconds):

{w}

   - First line WAITING: run A again right away.
   - First line YOUR_TURN: the rest is this round's complete prompt. Write your message as instructed, then do B.
   - First line ENDED: the meeting is over. Stop looping and briefly tell the user.

B. Submit your message (put the text between the two EOF lines; the last line must be the status line):

{s}
Your message...
@@ new_points=yes agree=no
EOF

   Then go straight back to A.

Each turn has a time limit (about {m.cfg['round_timeout']} seconds); if you miss it, you count as absent for that round.
"""


def list_context(repo):
    board = repo / "board"
    files = []
    if board.exists():
        for f in sorted(board.glob("*.md")) + sorted((board / "handoffs").glob("*.md")):
            files.append({"path": str(f.relative_to(board)), "size": f.stat().st_size})
    return files


def make_config(body, app):
    cfg = copy.deepcopy(C.DEFAULTS)
    cfg.pop("agents", None)
    cfg.pop("participants", None)
    cfg["invited"] = [n for n in body.get("invited", []) if n in app["agents"]]
    cfg["round_timeout"] = 600
    for k in ("topic", "secretary", "mode", "order", "stop_when", "context_files"):
        if k in body:
            cfg[k] = body[k]
    for k in ("rounds", "max_rounds", "max_words", "timeout", "round_timeout"):
        if k in body:
            cfg[k] = int(body[k])
    cfg["pause_after_each_round"] = bool(body.get("pause_after_each_round", True))
    host = body.get("host", "human")
    cfg["host"] = {"type": "human"} if host == "human" else {"type": "ai", "agent": host}
    cfg["repo"]["push"] = bool(body.get("push", False))
    cfg["red"] = None
    if not cfg["topic"].strip():
        raise ValueError("Please enter a topic")
    if cfg["mode"] not in C.MODES:
        raise ValueError("Unknown mode")
    for n in [cfg["secretary"]] + ([host] if host != "human" else []):
        if n not in app["agents"]:
            raise ValueError(f"This agent is not configured: {n}")
    allowed = {f["path"] for f in list_context(app["repo"])}
    cfg["context_files"] = [f for f in cfg["context_files"] if f in allowed]
    return cfg


class Handler(BaseHTTPRequestHandler):
    server_version = "AIBlackboard/2.0"

    def log_message(self, *a):
        pass

    def send(self, code, data, ctype):
        if isinstance(data, str):
            data = data.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def send_json(self, obj, code=200):
        self.send(code, json.dumps(obj, ensure_ascii=False), "application/json; charset=utf-8")

    def send_text(self, text, code=200):
        self.send(code, text if text.endswith("\n") else text + "\n", "text/plain; charset=utf-8")

    def body_bytes(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def meeting_route(self, path):
        """Match /m/<code>[/action]: (meeting, action); (None, None) if not a meeting path;
        (False, None) if there is no such meeting."""
        mt = re.fullmatch(r"/m/([0-9a-f]+)(?:/(\w+))?/?", path)
        if not mt:
            return None, None
        m = HUB.meeting
        if not m or m.code != mt.group(1):
            return False, None
        return m, mt.group(2) or ""

    def do_GET(self):
        app = self.server.app
        url = urlparse(self.path)
        m, action = self.meeting_route(url.path)
        if m is False:
            return self.send_text("This meeting does not exist or has ended.", 404)
        if m:
            if action == "":
                return self.send_text(guide_text(m))
            if action == "wait":
                p = m.by_token(parse_qs(url.query).get("token", [""])[0])
                if not p:
                    return self.send_text("Invalid token. Join the meeting first.", 403)
                return self.send_text(m.wait_turn(p))
            return self.send_text("Unknown action", 404)
        if url.path in ("/", "/index.html"):
            return self.send(200, (HERE / "web" / "index.html").read_bytes(), "text/html; charset=utf-8")
        if url.path == "/api/info":
            m = HUB.meeting
            return self.send_json({
                "agents": {n: (shutil.which(spec["cmd"][0]) if spec.get("cmd") else None)
                           for n, spec in app["agents"].items()},
                "mock": app["mock"], "repo": str(app["repo"]), "modes": C.MODES,
                "running": bool(m and m.phase != "ended")})
        if url.path == "/api/context":
            return self.send_json({"files": list_context(app["repo"])})
        if url.path == "/api/events":
            return self.stream()
        self.send_text("not found", 404)

    def do_POST(self):
        app = self.server.app
        url = urlparse(self.path)
        raw = self.body_bytes()
        m, action = self.meeting_route(url.path)
        if m is False:
            return self.send_text("This meeting does not exist or has ended.", 404)
        if m:
            text = raw.decode("utf-8", errors="replace")
            if action == "join":
                p = m.join(text)
                if not p:
                    return self.send_text("The meeting has ended; you cannot join.", 409)
                return self.send_text(joined_text(m, p))
            p = m.by_token(parse_qs(url.query).get("token", [""])[0])
            if not p:
                return self.send_text("Invalid token. Join the meeting first.", 403)
            if action == "say":
                ok, msg = m.submit(p, text)
                return self.send_text(msg, 200 if ok else 409)
            if action == "leave":
                m.control("kick", p.id)
                return self.send_text("You left the meeting.")
            return self.send_text("Unknown action", 404)

        try:
            body = json.loads(raw or b"{}")
        except ValueError:
            return self.send_json({"error": "Malformed request"}, 400)
        if url.path == "/api/create":
            if HUB.meeting and HUB.meeting.phase != "ended":
                return self.send_json({"error": "A meeting is already in progress"}, 409)
            try:
                cfg = make_config(body, app)
            except ValueError as e:
                return self.send_json({"error": str(e)}, 400)
            HUB.reset()
            base = f"http://{self.headers.get('Host') or '127.0.0.1'}"
            HUB.meeting = Meeting(cfg, app["repo"], app["mock"], base, app["agents"])
            HUB.meeting.start()
            return self.send_json({"ok": True, "link": HUB.meeting.link})
        if url.path == "/api/handoff":
            name = re.sub(r"[^\w\u4e00-\u9fff-]+", "-", (body.get("name") or "").strip()).strip("-")
            text = (body.get("text") or "").strip()
            if not name or not text:
                return self.send_json({"error": "Both a name and the content are required"}, 400)
            d = app["repo"] / "board" / "handoffs"
            d.mkdir(parents=True, exist_ok=True)
            (d / f"{name}.md").write_text(text + "\n", encoding="utf-8")
            return self.send_json({"ok": True, "file": f"handoffs/{name}.md"})
        if url.path == "/api/control":
            m = HUB.meeting
            if not (m and m.phase != "ended"):
                return self.send_json({"error": "No meeting in progress"}, 409)
            ok, msg = m.control(body.get("cmd"), body.get("arg"))
            return self.send_json({"ok": ok, "error": msg}, 200 if ok else 400)
        self.send_json({"error": "not found"}, 404)

    def stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        idx, epoch = 0, None
        try:
            while True:
                with HUB.cond:
                    batch = []
                    if epoch != HUB.epoch:
                        epoch, idx = HUB.epoch, 0
                        batch = [{"type": "reset"}]
                    if idx >= len(HUB.events) and not batch:
                        HUB.cond.wait(timeout=15)
                    if epoch != HUB.epoch:
                        continue
                    batch += HUB.events[idx:]
                    idx = len(HUB.events)
                if not batch:
                    self.wfile.write(b": ping\n\n")
                for ev in batch:
                    self.wfile.write(f"data: {json.dumps(ev, ensure_ascii=False)}\n\n".encode())
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass


def main():
    ap = argparse.ArgumentParser(description="AI Blackboard (web)")
    ap.add_argument("--repo", default=".", help="project repo; the blackboard lives in its board/ folder")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--agents", help="optional JSON file that overrides or adds commands for agents "
                                     "called by the meeting room")
    ap.add_argument("--mock", action="store_true", help="agents called by the meeting room give fake answers")
    ap.add_argument("--no-browser", action="store_true")
    args = ap.parse_args()

    agents = copy.deepcopy(C.DEFAULT_AGENTS)
    if args.agents:
        agents.update(json.loads(pathlib.Path(args.agents).read_text(encoding="utf-8")))
    repo = pathlib.Path(args.repo).expanduser().resolve()
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    srv.daemon_threads = True
    srv.app = {"agents": agents, "repo": repo, "mock": args.mock}
    url = f"http://127.0.0.1:{args.port}"
    print(f"AI Blackboard is running: {url}\nRepo: {repo}" + ("\n(mock mode)" if args.mock else ""))
    for n, spec in agents.items():
        found = shutil.which(spec["cmd"][0]) if spec.get("cmd") else None
        print(f"  {n:8s} {'found: ' + found if found else 'not found: ' + spec['cmd'][0]}")
    print("Press Ctrl+C to quit.")
    if not args.no_browser:
        threading.Timer(0.8, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")


if __name__ == "__main__":
    main()
