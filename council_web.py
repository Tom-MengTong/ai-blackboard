#!/usr/bin/env python3
"""AI Blackboard: web version (meeting-link mode).

Standard library only. Works like a human meeting:
  1. create a meeting in the browser and get a meeting link;
  2. paste the link to any agent that can run shell commands (Claude Code, Codex CLI, Gemini CLI, ...);
     it reads the instructions behind the link and joins by itself. No limit on the number of participants;
  3. optionally, let the meeting room call some agents itself (claude -p / codex exec / gemini -p);
  4. the host (you, or an AI) controls rounds, pacing and mode;
  5. everything said reaches every participant right away;
  6. to close, the host picks a secretary who writes the minutes; everyone gets them, confirms
     (or adds to them) and leaves; then the host ends the meeting and the room commits to git.

  python3 council_web.py                 # meet in the current directory (your project repo)
  python3 council_web.py --repo ~/proj   # choose the repo
  python3 council_web.py --mock          # agents called by the meeting room give fake answers
"""
import argparse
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
        # open task: {"kind": "turn"|"secretary"|"confirm", "round", "prompt", "deadline", "seq"}
        self.pending = None
        self.reply = None
        self.seen = 0            # how much of the meeting feed this participant has received
        self.confirmed = False   # confirmed the final minutes and left
        self.hist_mark = None    # how much of the discussion its last turn prompt already covered
        self.got_background = False   # it has already received the topic and background material
        self.state = "present"
        self.last_seen = time.time()

    def public(self):
        return {"id": self.id, "name": self.name, "kind": self.kind, "label": self.label,
                "state": self.state, "active": self.active, "confirmed": self.confirmed,
                "online": self.kind == "invited" or time.time() - self.last_seen < POLL_SECONDS + 30,
                "task_started": self.pending.get("started") if self.pending else None,
                "task_deadline": self.pending.get("deadline") if self.pending else None}


BRAND_RE = re.compile(r"claude|anthropic|gpt|openai|codex|chatgpt|gemini|google|bard|llama|meta\b|qwen|deepseek|"
                      r"mistral|grok|copilot|kimi|doubao|通义|文心|豆包", re.I)


def parse_join(text):
    """The join body: either just a name, or lines "name: ..." and "code name: ..."."""
    name = alias = None
    for line in (text or "").splitlines():
        m = re.match(r"\s*(?:code\s*name|alias|代号|化名)\s*[:：]\s*(.*)$", line, re.I)
        if m:
            alias = m.group(1).strip()
            continue
        m = re.match(r"\s*(?:name|名字|名称)\s*[:：]\s*(.*)$", line, re.I)
        if m:
            name = m.group(1).strip()
    if name is None and alias is None:
        name = (text or "").strip()
    alias = re.sub(r"\s+", " ", (alias or "")).strip().strip("\"'<>")[:30] or None
    return name or "", alias


TASK_STATE = {"turn": "speaking", "secretary": "writing minutes", "confirm": "reviewing minutes"}
CLOSING = ("choosing", "summarizing", "reviewing")


def is_confirmation(text):
    lines = [x for x in (text or "").splitlines() if x.strip() and not x.strip().startswith("@@")]
    return len(lines) == 1 and re.fullmatch(r"\W*confirmed\W*", lines[0].strip(), re.I) is not None


class Meeting(threading.Thread):
    def __init__(self, cfg, repo, mock, base_url, agent_specs):
        super().__init__(daemon=True)
        self.cfg, self.repo, self.mock = cfg, repo, mock
        self.code = secrets.token_hex(4)
        self.link = f"{base_url}/m/{self.code}"
        self.board = repo / cfg["repo"]["board_dir"]
        self.cond = threading.Condition(threading.RLock())
        # lobby -> running -> choosing -> summarizing -> reviewing -> ended
        self.phase = "lobby"
        self.start_evt, self.resume = threading.Event(), threading.Event()
        self.stop_requested = self.waiting = self.force_end = False
        self.in_round = False
        self.participants, self.order_ids = {}, []
        self.label_seq = 0
        self.entries = []        # finished rounds
        self.cur = []            # the round in progress (host messages included)
        self.feed = []           # everything said, in order, as pushed live to the participants
        self.skip_req = None
        self.ctx = ""
        self.session_dir = None
        self.state = {"mode": cfg["mode"], "mode_round": 0, "order": cfg["order"],
                      "done": 0, "rounds_left": cfg["rounds"], "host_msgs": [],
                      "host_owed": False}   # host must speak (or skip) before the next round
        self.agent_specs = agent_specs
        self.sec_choice, self.sec_evt = None, threading.Event()
        self.revising = False
        self.closing_round = False   # the host asked for one last converge round before the minutes
        self.auto_tried = set()       # fully automatic mode: secretaries already tried
        self.auto_last = None         # ... the one that wrote the current minutes
        self.auto_revised = False     # ... the minutes were already revised once
        self.auto_rev_tried = False   # ... the revision was already offered to that secretary
        self.minutes = None      # {"text", "state", "commit", "secretary"} once written
        self.additions = []      # [{"id", "label", "name", "text"}] during review
        self.review_action = None
        timeout = cfg["timeout"]
        mk = self.mk = lambda n: C.Agent(n, agent_specs.get(n, {}), timeout, str(repo), mock)
        self.ai_host = C.AIHost(mk(cfg["host"]["agent"])) if cfg["host"]["type"] == "ai" else None
        invited = list(cfg["invited"])
        random.shuffle(invited)
        for n in invited:
            self._add(n, n, "invited", mk(n))

    # ---------------- participants ----------------
    def _next_label(self):
        """Fallback code name for participants that did not choose one."""
        used = {p.label for p in self.participants.values()}
        while True:
            self.label_seq += 1
            n = self.label_seq
            lab = f"Participant {LABELS[n - 1] if n <= len(LABELS) else n}"
            if lab not in used:
                return lab

    def _add(self, pid, name, kind, agent=None, label=None):
        p = Participant(pid, name, kind, label or self._next_label(), agent)
        self.participants[pid] = p
        self.order_ids.append(pid)
        return p

    def ordered(self):
        return [self.participants[i] for i in self.order_ids]

    def join(self, text):
        """Returns (participant, None) or (None, error message)."""
        name, alias = parse_join(text)
        with self.cond:
            if self.phase in CLOSING + ("ended",):
                return None, "The meeting has ended; you cannot join."
            if alias:
                if BRAND_RE.search(alias):
                    return None, ("Choose a code name that does not reveal your model or company "
                                  "(no Claude, GPT, Codex, Gemini and the like). Join again with another code name.")
                if alias.lower() in {q.label.lower() for q in self.participants.values()} \
                        or alias.lower() in ("host", "you", "主持人", "secretary"):
                    return None, f'The code name "{alias}" is already taken. Join again with another code name.'
            base = re.sub(r"\s+", " ", name).strip()[:40] or alias or "anonymous agent"
            pid, i = base, 2
            while pid in self.participants:
                pid, i = f"{base}#{i}", i + 1
            p = self._add(pid, pid, "joined", label=alias)
            p.seen = len(self.feed)   # a newcomer gets the history in its first turn's prompt
            HUB.emit(type="message", role="system", speaker="system",
                     text=f"{pid} joined the meeting ({p.label})",
                     key="joined", args={"name": pid, "label": p.label})
            self.emit_people()
            return p, None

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
        HUB.emit(type="people", people=[p.public() for p in self.ordered()])

    def secretary_options(self):
        """Who can write the minutes: participants still in the meeting via the link,
        and the agents the meeting room can call itself."""
        opts = [{"id": f"p:{p.id}", "kind": "participant", "name": p.name, "label": p.label}
                for p in self.ordered() if p.kind == "joined" and p.active]
        for n, spec in self.agent_specs.items():
            ok = self.mock or bool(spec.get("cmd") and shutil.which(spec["cmd"][0]))
            opts.append({"id": f"a:{n}", "kind": "agent", "name": n, "available": ok})
        return opts

    def emit_status(self):
        s = self.state
        review = None
        if self.phase in ("reviewing", "choosing", "summarizing") and self.session_dir:
            people = [p for p in self.participants.values()]
            review = {"has_minutes": bool(self.minutes),
                      "additions": [dict(a) for a in self.additions],
                      "pending": [p.label for p in people if p.active and not p.confirmed],
                      "confirmed": [p.label for p in people if p.confirmed],
                      "all_left": not any(p.active for p in people)}
        HUB.emit(type="status", phase=self.phase, code=self.code, link=self.link,
                 mode=s["mode"], order=s["order"], done=s["done"], rounds_left=s["rounds_left"],
                 max_rounds=self.cfg["max_rounds"], waiting=self.waiting, in_round=self.in_round,
                 stopping=self.stop_requested, host_owed=s["host_owed"],
                 host_turn=self.cfg.get("host_turn", False), revising=self.revising,
                 closing_round=self.closing_round, round_timeout=self.cfg["round_timeout"],
                 auto=bool(self.cfg.get("auto")),
                 secretary_options=self.secretary_options() if self.phase == "choosing" else None,
                 review=review, running=self.phase in ("lobby", "running") + CLOSING)

    # ---------------- what participants see ----------------
    def render_items(self, items, p):
        out = []
        for e in items:
            if e["speaker"] == "HOST":
                who = "Host"
            elif e["speaker"] == p.id:
                who = f"You ({p.label})"
            else:
                q = self.participants.get(e["speaker"])
                who = q.label if q else "?"
            out.append(f"**{who}** (round {e['round']}): {C.strip_status(e['text'])}")
        return "\n\n".join(out)

    def task_text(self, p):
        t = p.pending
        left = int(t["deadline"] - time.time())
        since = [e for e in self.feed[t["seq"]:] if e["speaker"] != p.id]
        p.seen = len(self.feed)
        rule = "------------------------------------------------------------\n"
        if t["kind"] == "secretary":
            head = ("The discussion is over and the host chose you as its secretary "
                    f"(about {left} seconds left). Write the minutes following the prompt below and "
                    "submit them with the say command (no status line needed this time), "
                    "then go straight back to the wait command.\n")
        elif t["kind"] == "confirm":
            head = ("The minutes are ready. Read them and answer with the say command (no status line needed): "
                    "either exactly CONFIRMED, or your additions or corrections. "
                    "Then go straight back to the wait command.\n")
        else:
            head = (f"Round {t['round']}: it is your turn to speak (about {left} seconds left). "
                    "Write your message following the prompt below, submit it with the say command, "
                    "then go straight back to the wait command.\n")
        extra = ("\n## Said after this prompt was prepared\n" + self.render_items(since, p) + "\n") if since else ""
        return "YOUR_TURN\n" + head + rule + t["prompt"] + extra

    def ended_text(self, p):
        if p.confirmed and not p.active:
            return ("ENDED\nEveryone has confirmed the minutes, and the meeting is over for you. Thank you. "
                    "Stop looping and briefly tell the user.")
        if not p.active:
            return "ENDED\nYou were removed from the meeting. Stop looping and briefly tell the user."
        msg = "ENDED\nThe host has ended the meeting."
        if self.minutes:
            msg += ("\nHere are the final minutes and the updated state.md for your records.\n\n"
                    f"## Minutes\n{self.minutes['text']}\n\n## state.md\n{self.minutes['state']}\n")
        elif self.session_dir:
            msg += f"\nNo minutes were written. The full transcript is in {self.session_dir / 'transcript.md'}."
        return msg + "\nStop looping and briefly tell the user."

    # ---------------- API for remote agents ----------------
    def wait_turn(self, p):
        end = time.time() + POLL_SECONDS
        with self.cond:
            while True:
                p.last_seen = time.time()
                if self.phase == "ended" or not p.active:
                    return self.ended_text(p)
                if p.pending and p.reply is None:
                    return self.task_text(p)
                new = [e for e in self.feed[p.seen:] if e["speaker"] != p.id]
                if new:
                    p.seen = len(self.feed)
                    return ("NEW_MESSAGE\nNew in the meeting. It is not your turn: you may think about it, "
                            "but do not submit anything now. Run the wait command again right away.\n"
                            "------------------------------------------------------------\n"
                            + self.render_items(new, p))
                p.seen = len(self.feed)
                if time.time() >= end:
                    hint = ("The meeting has not started yet" if self.phase == "lobby" else
                            "The discussion is over; the minutes are being prepared" if self.phase in CLOSING
                            else "It is not your turn yet")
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
            return True, "Submitted. Go straight back to the wait command."

    # ---------------- tasks (a turn, writing minutes, confirming them) ----------------
    def start_task(self, p, kind, prompt, rnd=None):
        """Give p an open task; called with self.cond held. Room-called agents answer in a thread."""
        now = time.time()
        task = {"kind": kind, "round": rnd, "prompt": prompt, "seq": len(self.feed),
                "started": now, "deadline": now + self.cfg["round_timeout"]}
        p.pending, p.reply, p.state = task, None, TASK_STATE[kind]
        if kind != "confirm":
            HUB.emit(type="typing", speaker=p.id if kind == "turn" else f"Secretary ({p.name})",
                     label=p.label if kind == "turn" else None,
                     role="secretary" if kind == "secretary" else None, agent=p.name, on=True,
                     started=task["started"], deadline=task["deadline"])
        if p.kind == "invited":
            def call():
                if self.mock:
                    time.sleep(random.uniform(0.8, 2.5))
                text = C.speak(p.agent, prompt)
                with self.cond:
                    if p.pending is task:
                        p.reply = text if not text.startswith("(call failed") or kind == "turn" else ""
                        self.cond.notify_all()
            threading.Thread(target=call, daemon=True).start()
        self.cond.notify_all()
        self.emit_people()

    def close_task(self, p, state):
        kind = p.pending["kind"] if p.pending else None
        p.pending, p.reply = None, None
        if p.active:
            p.state = state
        if kind in ("turn", "secretary"):
            HUB.emit(type="typing", speaker=p.id if kind == "turn" else f"Secretary ({p.name})", on=False)
        self.emit_people()

    def publish(self, entry):
        """Push something said to every participant right away."""
        self.feed.append(entry)
        self.cond.notify_all()

    # ---------------- host actions ----------------
    def control(self, cmd, arg):
        with self.cond:
            s = self.state
            if cmd == "start" and self.phase == "lobby":
                if not any(p.active for p in self.participants.values()):
                    return False, "Nobody has joined yet"
                if arg in ("parallel", "sequential"):
                    s["order"] = self.cfg["order"] = arg
                self.start_evt.set()
            elif cmd == "say" and arg and self.phase in ("lobby", "running"):
                entry = {"round": s["done"] + 1, "mode": s["mode"], "speaker": "HOST", "text": arg}
                if self.in_round:
                    self.cur.append(entry)          # the next speakers' prompts include it
                else:
                    s["host_msgs"].append(arg)      # recorded at the start of the next round
                self.publish(entry)
                HUB.emit(type="message", role="host", speaker="You (host)", text=arg)
                self.host_turn_done()
            elif cmd == "skip_turn":
                self.host_turn_done()
            elif cmd == "mode" and arg in C.MODES:
                if arg != s["mode"]:
                    s["mode"], s["mode_round"] = arg, 0
            elif cmd == "order" and arg in ("parallel", "sequential"):
                s["order"] = arg
            elif cmd == "move" and isinstance(arg, dict) and arg.get("id") in self.participants \
                    and arg.get("dir") in (-1, 1):
                i = self.order_ids.index(arg["id"])
                j = i + arg["dir"]
                if 0 <= j < len(self.order_ids):
                    self.order_ids[i], self.order_ids[j] = self.order_ids[j], self.order_ids[i]
                self.emit_people()
            elif cmd == "skip" and self.in_round and arg in self.participants \
                    and self.participants[arg].pending and self.participants[arg].pending["kind"] == "turn":
                self.skip_req = arg
                self.cond.notify_all()
            elif cmd == "closing_round" and self.phase == "running" and self.waiting:
                s["mode"], s["mode_round"], s["rounds_left"] = "converge", 0, 1
                s["host_owed"] = False
                self.closing_round = True
                self.resume.set()
            elif cmd == "rounds":
                s["rounds_left"] = max(0, min(int(arg), self.cfg["max_rounds"] - s["done"]))
            elif cmd == "continue":
                if s["host_owed"]:
                    return False, "It is your turn to speak first (or skip it)"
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
            elif cmd == "secretary" and self.phase == "choosing" and isinstance(arg, str) and (
                    arg == "skip" or any(o["id"] == arg for o in self.secretary_options())):
                self.sec_choice = arg
                self.sec_evt.set()
            elif cmd in ("revise", "append", "finish") and self.phase == "reviewing":
                if cmd in ("revise", "append") and not self.additions:
                    return False, "There are no additions"
                if cmd == "revise" and not self.minutes:
                    return False, "There are no minutes to revise"
                self.review_action = cmd
                self.cond.notify_all()
            elif cmd == "stop" and self.phase in ("lobby", "running"):
                self.stop_requested = True
                self.resume.set()
                self.start_evt.set()
                self.cond.notify_all()
            else:
                return False, "Invalid action"
            self.emit_status()
            return True, ""

    def host_turn_done(self):
        """The host spoke (or skipped) in its turn: go straight on to the next round if one is planned."""
        s = self.state
        if s["host_owed"]:
            s["host_owed"] = False
            if self.waiting and s["rounds_left"] > 0:
                self.resume.set()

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

    def save_transcript(self):
        if self.session_dir and self.entries:
            (self.session_dir / "transcript.md").write_text(
                f"# {self.cfg['topic']}\n" + C.full_transcript(self.entries), encoding="utf-8")

    def _run(self):
        cfg = self.cfg
        prev = next((x for x in list_sessions(self.repo) if x["id"] == cfg.get("continues")), None)
        HUB.emit(type="session", topic=cfg["topic"], code=self.code, link=self.link,
                 host=cfg["host"], mock=self.mock,
                 continues={"id": prev["id"], "time": prev["time"], "topic": prev["topic"]} if prev else None)
        self.emit_people()
        self.emit_status()
        state_md = self.board / "state.md"
        if not C.uses_shared_state(cfg):
            HUB.emit(type="state", text="", unused=True)
        elif state_md.exists():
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
        if C.uses_shared_state(cfg) and state_md.exists():
            shutil.copyfile(state_md, self.session_dir / "state_before.md")
        HUB.emit(type="message", role="system", speaker="system",
                 text=f"Records of this meeting are saved in {self.session_dir} "
                      "(transcript.md is updated after every round)",
                 key="records_at", args={"dir": str(self.session_dir)})

        def title(f):
            if prev and f.startswith(f"sessions/{prev['id']}/"):
                what = "Minutes" if f.endswith("minutes.md") else "Full transcript"
                return f"{what} of the earlier meeting this one continues ({prev['time']}, topic: {prev['topic']})"
            return f
        self.ctx = "\n\n".join(
            f"### {title(f)}\n{(self.board / f).read_text(encoding='utf-8')}"
            for f in cfg["context_files"] if (self.board / f).exists())
        self.emit_status()

        s = self.state
        while s["rounds_left"] > 0 and s["done"] < cfg["max_rounds"] and not self.stop_requested:
            last = self.round()
            self.save_transcript()
            reason = C.should_stop(cfg, last, s) if last else None
            human_decides = not self.ai_host and cfg["pause_after_each_round"]
            if reason and human_decides:
                if s["rounds_left"] > 0:
                    HUB.emit(type="message", role="system", speaker="system",
                             text=f"Stop condition met: {reason}. You can end the discussion now or keep going.",
                             key="stop_suggest", args={"reason": reason})
            elif reason:
                HUB.emit(type="message", role="system", speaker="system", text=f"Stop condition met: {reason}",
                         key="stop_met", args={"reason": reason})
                with self.cond:
                    s["rounds_left"] = 0
            with self.cond:
                s["host_owed"] = bool(cfg.get("host_turn")) and not self.ai_host and bool(last) \
                    and not self.stop_requested and not self.closing_round
            if self.stop_requested or s["done"] >= cfg["max_rounds"] or self.closing_round:
                break
            if self.ai_host and last:
                who = f"Host ({cfg['host']['agent']})"
                HUB.emit(type="typing", speaker=who, role="host", agent=cfg["host"]["agent"], on=True)
                d = self.ai_host.decide(s, cfg, C.render_history(self.entries, self.labels(), None))
                HUB.emit(type="typing", speaker=who, role="host", agent=cfg["host"]["agent"], on=False)
                with self.cond:
                    msg = d.get("message")
                    C.apply_decision(s, d, cfg)
                    if msg:   # apply_decision already queued it for the next round
                        self.publish({"round": s["done"] + 1, "mode": s["mode"], "speaker": "HOST", "text": msg})
                desc = describe(d)
                if msg or desc:
                    HUB.emit(type="message", role="host", speaker=who, agent=cfg["host"]["agent"],
                             text=(msg or "") + (f"\n\n<small>{desc}</small>" if desc else ""),
                             msg=msg or "", decision={k: d.get(k) for k in ("action", "mode", "order", "rounds_left")})
                self.emit_status()
            elif cfg.get("auto") and not last:
                HUB.emit(type="message", role="system", speaker="system",
                         text="Nobody spoke in this round, so the discussion ends here.", key="auto_nobody")
                break
            elif cfg["pause_after_each_round"] or not last or s["host_owed"]:
                self.resume.clear()
                self.waiting = True
                self.emit_status()
                self.resume.wait()
                self.waiting = False
                self.emit_status()

        if cfg.get("auto") and not self.stop_requested and not self.closing_round \
                and s["done"] < cfg["max_rounds"] and any(e["speaker"] != "HOST" for e in self.entries):
            with self.cond:
                s["mode"], s["mode_round"], s["rounds_left"] = "converge", 0, 1
                self.closing_round = True
            HUB.emit(type="message", role="system", speaker="system",
                     text="Fully automatic mode: one closing round, then the minutes.", key="auto_closing")
            self.emit_status()
            if self.round():
                self.save_transcript()

        with self.cond:
            s["host_owed"] = False
            for p in self.participants.values():
                if p.pending:
                    self.close_task(p, "present")
            for msg in s["host_msgs"]:   # words the host said after the last round
                self.entries.append({"round": s["done"], "mode": s["mode"], "speaker": "HOST", "text": msg})
            s["host_msgs"] = []
            self.cond.notify_all()
        self.save_transcript()
        if not any(e["speaker"] != "HOST" for e in self.entries):
            HUB.emit(type="done", text="Nobody spoke; no minutes written.", key="nobody_spoke")
            return
        self.closing()

    # ---------------- closing: minutes -> everyone confirms and leaves -> host ends ----------------
    def auto_secretary(self, revising):
        """Fully automatic mode: the secretary is whoever spoke first (the next one if that fails).
        A revision goes back to the secretary who wrote the minutes."""
        if revising and self.auto_last and not self.auto_rev_tried:
            self.auto_rev_tried = True
            return self.auto_last
        usable = {o["id"] for o in self.secretary_options() if o["kind"] == "participant" or o.get("available")}
        first = []
        for e in self.entries:
            if e["speaker"] != "HOST" and e["speaker"] not in first:
                first.append(e["speaker"])
        for pid in first:
            p = self.participants.get(pid)
            if not p:
                continue
            choice = f"p:{pid}" if p.kind == "joined" else f"a:{p.name}"
            if choice in usable and choice not in self.auto_tried:
                self.auto_tried.add(choice)
                return choice
        return "skip"

    def choose_secretary(self, revising=False):
        """Wait for the host's choice: "p:<id>", "a:<name>", or "skip" (None when cancelling a revision)."""
        with self.cond:
            self.phase, self.sec_choice, self.revising = "choosing", None, revising
            self.sec_evt.clear()
            self.cond.notify_all()
        self.emit_status()
        if self.cfg.get("auto"):
            choice = self.auto_secretary(revising)
            if choice != "skip":
                self.auto_last = choice
                kind, _, name = choice.partition(":")
                who = self.participants[name].name if kind == "p" else name
                HUB.emit(type="message", role="system", speaker="system",
                         text=f"Fully automatic mode: {who} writes the minutes.",
                         key="auto_secretary", args={"name": who})
            else:
                HUB.emit(type="message", role="system", speaker="system",
                         text="Fully automatic mode: nobody is left who can write the minutes.", key="auto_no_secretary")
            return None if (revising and choice == "skip") else choice
        self.sec_evt.wait()
        return None if (revising and self.sec_choice == "skip") else self.sec_choice

    def get_minutes(self, revising=False):
        """Loop until a secretary delivers. Returns True if minutes were written, False if skipped/cancelled."""
        while True:
            choice = self.choose_secretary(revising)
            if choice in (None, "skip"):
                return False
            with self.cond:
                self.phase = "summarizing"
            self.emit_status()
            raw, sec, legend = self.write_minutes(choice, revising)
            if raw:
                break
            HUB.emit(type="message", role="system", speaker="system",
                     text=f"{sec} did not deliver the minutes. Choose another secretary.",
                     key="secretary_failed", args={"name": sec})
        self.cfg["secretary"] = sec
        (self.session_dir / "config.json").write_text(
            json.dumps(self.cfg, ensure_ascii=False, indent=2), encoding="utf-8")
        commit = C.apply_secretary_output(self.cfg, self.board, self.session_dir, raw, legend)
        self.minutes = {"text": (self.session_dir / "minutes.md").read_text(encoding="utf-8"),
                        "state": (self.session_dir / "state.md").read_text(encoding="utf-8")
                        if (self.session_dir / "state.md").exists() else "", "commit": commit, "secretary": sec}
        self.emit_minutes(sec)
        return True

    def emit_minutes(self, sec):
        HUB.emit(type="minutes", text=self.minutes["text"])
        HUB.emit(type="message", role="secretary", speaker=f"Secretary ({sec})", agent=sec,
                 text=self.minutes["text"])
        if self.minutes["state"]:
            HUB.emit(type="state", text=self.minutes["state"])

    def confirm_prompt(self, revised):
        if not self.minutes:
            return (f"The meeting ended without minutes. The full transcript is saved at "
                    f"{self.session_dir / 'transcript.md'}.\n\n"
                    f"{C.CONFIRM_REPLY}, or reply with anything you want added to the record.\n")
        return (f"The discussion is over. Below are the {'revised ' if revised else ''}minutes and the updated "
                f"state.md. Read them carefully.\n"
                f"- {C.CONFIRM_REPLY}. Then keep running the wait command: everyone leaves together once all "
                "participants have confirmed. If someone adds something, you see it, and you may get updated minutes "
                "to confirm again.\n"
                "- Otherwise reply with your additions or corrections, specifically. Everyone sees them, and the host "
                "decides how to handle them.\n\n"
                f"## Minutes\n{self.minutes['text']}\n\n## Updated state.md\n{self.minutes['state']}\n")

    def ask_confirmation(self, targets, revised=False):
        prompt = self.confirm_prompt(revised)
        for p in targets:
            p.confirmed = False
        with self.cond:
            self.phase, self.review_action, self.revising = "reviewing", None, False
            for p in targets:
                if p.active:
                    if p.pending:
                        self.close_task(p, "present")
                    self.start_task(p, "confirm", prompt)
        self.emit_status()

    def closing(self):
        has = self.get_minutes()
        if not has:
            HUB.emit(type="message", role="system", speaker="system",
                     text=f"No minutes. The transcript is in {self.session_dir}",
                     key="no_minutes", args={"dir": str(self.session_dir)})
        self.ask_confirmation([p for p in self.ordered() if p.active])
        while True:
            with self.cond:
                for p in self.ordered():
                    t = p.pending
                    if not t or t["kind"] != "confirm":
                        continue
                    if p.reply is not None:
                        text = p.reply
                        if is_confirmation(text):
                            p.confirmed = True
                            self.close_task(p, "confirmed, waiting for others")
                            HUB.emit(type="message", role="system", speaker="system",
                                     text=f"{p.name} confirmed the minutes",
                                     key="confirmed", args={"name": p.name, "label": p.label})
                        else:
                            add = C.strip_status(text)
                            self.additions = [a for a in self.additions if a["id"] != p.id]
                            self.additions.append({"id": p.id, "label": p.label, "name": p.name, "text": add})
                            self.close_task(p, "has additions")
                            # everyone still in the meeting sees it right away
                            self.publish({"round": self.state["done"], "mode": self.state["mode"], "speaker": p.id,
                                          "text": f"(addition to the minutes) {add}"})
                            HUB.emit(type="message", role="participant", speaker=p.id, label=p.label,
                                     kind=p.kind, text=add, addition=True)
                        self.emit_status()
                    elif not p.active or time.time() > t["deadline"]:
                        self.close_task(p, "no reply")
                        self.emit_status()
                self.release_if_all_confirmed()
                action, self.review_action = self.review_action, None
                if action is None and self.cfg.get("auto") and not any(
                        p.pending and p.pending["kind"] == "confirm" for p in self.participants.values()):
                    if not self.additions:
                        action = "finish"
                    elif self.minutes and not self.auto_revised:
                        action, self.auto_revised = "revise", True
                    else:
                        action = "append"
                if action is None:
                    self.cond.wait(timeout=1)
                    continue
            if action == "finish":
                break
            if action == "append":
                extra = "\n## Additions from participants\n" + "\n".join(
                    f"- {a['label']} ({a['name']}): {a['text']}" for a in self.additions) + "\n"
                if self.minutes:
                    self.minutes["text"] += extra
                    (self.session_dir / "minutes.md").write_text(self.minutes["text"], encoding="utf-8")
                    self.emit_minutes(self.minutes["secretary"])
                else:
                    (self.session_dir / "additions.md").write_text(extra, encoding="utf-8")
                self.additions = []
                self.ask_confirmation([p for p in self.ordered() if p.active], revised=True)
            elif action == "revise":
                if self.get_minutes(revising=True):
                    self.additions = []
                    self.ask_confirmation([p for p in self.ordered() if p.active], revised=True)
                else:
                    with self.cond:
                        self.phase, self.revising = "reviewing", False
                    self.emit_status()
        self.finish()

    def release_if_all_confirmed(self):
        """Once everyone still here has confirmed the current minutes (and nothing is left to handle),
        they all leave together. Called with self.cond held."""
        here = [p for p in self.participants.values() if p.active]
        if not here or self.additions or not all(p.confirmed and not p.pending for p in here):
            return
        for p in here:
            p.active, p.state = False, "confirmed and left"
        HUB.emit(type="message", role="system", speaker="system",
                 text="Everyone has confirmed the minutes and left the meeting. You can end the meeting.",
                 key="all_left")
        self.cond.notify_all()
        self.emit_people()
        self.emit_status()

    def finish(self):
        """The host ended the meeting: commit the records."""
        cfg = self.cfg
        with self.cond:
            for p in self.participants.values():
                if p.pending:
                    self.close_task(p, "present")
        note, committed, pushed = "", None, None
        msg = self.minutes["commit"] if self.minutes else f"board: {cfg['topic'][:40]} (no minutes)"
        if cfg["repo"]["commit"] and (self.repo / ".git").exists():
            rel = str(self.board.relative_to(self.repo))
            if C.git(self.repo, "add", rel) and C.git(self.repo, "commit", "-m", msg):
                note, committed = f"Committed: {msg}", msg
                if cfg["repo"]["push"]:
                    pushed = C.git(self.repo, "push")
                    note += ", pushed" if pushed else ", push failed (see the terminal)"
        HUB.emit(type="done", text=f"Done. Records are in {self.session_dir}" + (f"\n{note}" if note else ""),
                 key="done", args={"dir": str(self.session_dir), "commit": committed, "pushed": pushed})

    def write_minutes(self, choice, revising=False):
        """Have the chosen secretary write (or revise) the minutes: (raw output or None, name, legend)."""
        kind, _, name = choice.partition(":")
        p = self.participants.get(name) if kind == "p" else None
        if kind == "p" and (not p or not p.active):
            return None, name, ""
        sec = p.name if p else name
        if p:
            prompt = C.secretary_prompt(
                self.cfg, self.board, self.entries,
                transcript=C.render_history(self.entries, self.labels(), None),
                intro=C.SECRETARY_INTRO_PARTICIPANT.format(me=p.label))
            spoke = {e["speaker"] for e in self.entries if e["speaker"] != "HOST"}
            legend = "\n---\nCode names: " + ", ".join(
                f"{q.label} = {q.name}" for q in self.ordered() if q.id in spoke) + "\n"
        else:
            legend = ""
            prompt = C.secretary_prompt(self.cfg, self.board, self.entries)
        if revising and self.minutes:
            adds = "\n".join(f"- {a['label']}" + ("" if p else f" ({a['name']})") + f": {a['text']}"
                             for a in self.additions)
            prompt += (f"\n## This is a revision\nThe current minutes are below, and participants sent the additions "
                       f"or corrections listed after them. Write the revised minutes and the revised state.md "
                       f"in the same three-section format, taking the additions into account where they are right.\n\n"
                       f"### Current minutes\n{self.minutes['text']}\n\n### Additions\n{adds}\n")
        if p:
            with self.cond:
                if p.pending:
                    self.close_task(p, "present")
                self.start_task(p, "secretary", prompt)
                while p.reply is None and p.active and time.time() < p.pending["deadline"]:
                    self.cond.wait(timeout=1)
                raw = p.reply
                self.close_task(p, "present")
        else:
            HUB.emit(type="typing", speaker=f"Secretary ({sec})", role="secretary", agent=sec, on=True)
            raw = C.speak(self.mk(name), prompt)
            HUB.emit(type="typing", speaker=f"Secretary ({sec})", on=False)
            if raw.startswith("(call failed"):
                HUB.emit(type="error", text=raw)
                raw = None
        return raw, sec, legend

    # ---------------- one round ----------------
    def round(self):
        cfg, s = self.cfg, self.state
        with self.cond:
            rnd, mode, mode_round, order = s["done"] + 1, s["mode"], s["mode_round"] + 1, s["order"]
            self.cur = [{"round": rnd, "mode": mode, "speaker": "HOST", "text": m} for m in s["host_msgs"]]
            s["host_msgs"] = []
            roster = [p for p in self.ordered() if p.active]
            self.force_end, self.in_round, self.skip_req = False, True, None
            for p in roster:
                p.state = "waiting"
        if cfg["red"] is None and roster:
            cfg["red"] = roster[0].id
        blind = mode == "cross_review" and mode_round == 1
        parallel = order == "parallel" or blind
        HUB.emit(type="round", round=rnd, mode=mode, mode_name=C.mode_name(mode),
                 order="parallel" if parallel else "sequential", blind=blind)
        self.emit_people()
        self.emit_status()

        def prompt_for(p):
            seen = self.entries + self.cur
            if blind:
                seen = [e for e in seen if e["speaker"] == "HOST" or e["round"] < rnd]
            # A link participant keeps its own session and gets every message live, so after its first
            # turn it only needs what is new; agents the room calls have no memory and get everything.
            incremental = p.kind == "joined" and p.hist_mark is not None and not blind
            visible = seen[p.hist_mark:] if incremental else seen
            if not blind:
                p.hist_mark = len(seen)
            # likewise the topic and background material are sent once, in its first turn
            brief = p.kind == "joined" and p.got_background
            if p.kind == "joined":
                p.got_background = True
            return C.build_prompt(cfg, self.ctx, p.id, self.labels(), rnd, mode, mode_round, visible,
                                  incremental=incremental, brief=brief,
                                  refetch=f'curl -s "{self.link}/background?token={p.token}"')

        def record(p, text):
            m = C.STATUS_RE.search(text)
            entry = {"round": rnd, "mode": mode, "speaker": p.id, "text": text,
                     "new_points": m.group(1).lower() if m else None,
                     "agree": m.group(2).lower() if m else None}
            self.cur.append(entry)
            if not blind:
                self.publish(entry)
            HUB.emit(type="message", role="participant", speaker=p.id, label=p.label,
                     kind=p.kind, text=C.strip_status(text), round=rnd,
                     new_points=entry["new_points"], agree=entry["agree"])

        if not roster:
            HUB.emit(type="message", role="system", speaker="system", text="No participants; round skipped.",
                     key="no_participants")
        with self.cond:
            started, open_, current = set(), {}, None
            if parallel:
                for p in roster:
                    started.add(p.id)
                    open_[p.id] = p
                    self.start_task(p, "turn", prompt_for(p), rnd)
            while roster:
                interrupted = self.force_end or self.stop_requested
                for p in list(open_.values()):
                    if p.reply is not None:
                        record(p, p.reply)
                        self.close_task(p, "spoke")
                        del open_[p.id]
                    elif not p.active or interrupted or time.time() > p.pending["deadline"]:
                        self.close_task(p, "missed this round")
                        del open_[p.id]
                        HUB.emit(type="message", role="system", speaker="system",
                                 text=f"{p.label} ({p.name}) did not speak this round",
                                 key="absent", args={"label": p.label, "name": p.name})
                if current and current.id not in open_:
                    current = None
                if interrupted:
                    break
                if not parallel:
                    if current and self.skip_req == current.id:
                        current.state = "skipped, still thinking"
                        HUB.emit(type="message", role="system", speaker="system",
                                 text=f"{current.label} ({current.name}) was skipped for now; "
                                      "it can still submit later in this round",
                                 key="skipped", args={"label": current.label, "name": current.name})
                        self.emit_people()
                        current = None
                    self.skip_req = None
                    if current is None:
                        nxt = next((p for p in self.ordered()
                                    if p in roster and p.active and p.id not in started), None)
                        if nxt:
                            current = nxt
                            started.add(nxt.id)
                            open_[nxt.id] = nxt
                            self.start_task(nxt, "turn", prompt_for(nxt), rnd)
                if not open_:
                    break
                self.cond.wait(timeout=1)
            if blind:
                for e in self.cur:
                    if e["speaker"] != "HOST":
                        self.publish(e)
            self.entries.extend(self.cur)
            self.cur = []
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
    rules = m.cfg.get("rules")
    rules_block = f"\nMeeting rules set by the host (they are repeated in every turn's prompt):\n{rules}\n" if rules else ""
    return f"""You are invited to an AI discussion (AI Blackboard).

Topic: {m.cfg['topic']}

Rules:
- You take part under a code name you choose yourself and discuss as an equal with other AIs, replying to each
  other directly. Nobody sees which model you are.
  The host controls the rounds, pacing and discussion mode.
- Whatever anyone says reaches you right away, so you can think while others speak.
  Each time it is your turn you receive a complete prompt; just follow it.
- At the end, the minutes are sent to everyone. You confirm them (or add to them), then leave.
- This is a pure discussion: do not modify any files or do anything unrelated to the discussion.
{rules_block}
How to take part (run curl commands in a shell):

Step 1: join the meeting. Fill in the two lines:
- name: a name the host will recognize, e.g. "Claude Code (number theory project)". Only the host sees it.
- code name: a short pseudonym the other AIs will see, e.g. "Euler" or "Lin". It must not reveal your model or
  company. If you took part in an earlier meeting on this topic, use the same code name again.

curl -s -X POST "{m.link}/join" --data-binary @- <<'EOF'
name: <your name>
code name: <your code name>
EOF

If the code name is taken or not allowed, the reply says so: join again with another one.

The response contains your personal token and the commands to run in a loop. Follow them.
"""


def joined_text(m, p):
    w = f'curl -s "{m.link}/wait?token={p.token}"'
    s = f'curl -s -X POST "{m.link}/say?token={p.token}" --data-binary @- <<\'EOF\''
    return f"""JOINED
You have joined the meeting under the code name "{p.label}". The other AIs only know this code name.

Now loop until the meeting ends, without stopping to ask the user:

A. Wait (each call blocks for up to about {POLL_SECONDS} seconds):

{w}

   - First line WAITING: run A again right away.
   - First line NEW_MESSAGE: someone just spoke. Read it and think about it, but do not submit anything;
     run A again right away.
   - First line YOUR_TURN: the rest is your task (your turn to speak, writing the minutes,
     or confirming the minutes). Write your answer as instructed, then do B. Your first turn includes the
     topic and background material; later turns do not repeat them, so keep them in mind.
   - First line ENDED: the meeting is over (or you have left it). Stop looping and briefly tell the user.

B. Submit your answer (put the text between the two EOF lines; in discussion turns the last line must be
   the status line):

{s}
Your message...
@@ new_points=yes agree=no
EOF

   Then go straight back to A.

At the end you will get the minutes as a YOUR_TURN task: reply exactly CONFIRMED if you have nothing to add,
or reply with your additions. Keep running A afterwards: everyone leaves together once all have confirmed,
and if the minutes change you get the new version to confirm again.

Each turn has a time limit (about {m.cfg['round_timeout']} seconds); if you miss it, you count as absent for that round.
"""


def list_sessions(repo):
    """Past meetings, newest first, for "continue an earlier meeting"."""
    out = []
    root = repo / "board" / "sessions"
    if not root.exists():
        return out
    for d in sorted((x for x in root.iterdir() if x.is_dir()), reverse=True):
        mt = re.match(r"(\d{4})(\d{2})(\d{2})-(\d{2})(\d{2})(\d{2})", d.name)
        if not mt:
            continue
        try:
            cfg = json.loads((d / "config.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            cfg = {}
        tr = d / "transcript.md"
        text = tr.read_text(encoding="utf-8") if tr.exists() else ""
        speakers = set(re.findall(r"^### (.+)$", text, re.M)) - {"Host"}
        rounds = len(re.findall(r"^## Round ", text, re.M))
        if not rounds:
            continue   # nothing was said; nothing to continue from
        y, mo, da, h, mi, _ = mt.groups()
        out.append({"id": d.name, "time": f"{y}-{mo}-{da} {h}:{mi}", "topic": cfg.get("topic") or d.name,
                    "people": len(speakers), "rounds": rounds,
                    "minutes": (d / "minutes.md").exists(), "continues": cfg.get("continues")})
    return out


def session_file(repo, sid, name):
    """board-relative path of a past meeting's minutes.md / transcript.md, or None."""
    if name not in ("minutes.md", "transcript.md") or not re.fullmatch(r"[^/\\]+", sid or "") or sid.startswith("."):
        return None
    f = repo / "board" / "sessions" / sid / name
    return f"sessions/{sid}/{name}" if f.is_file() else None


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
    cfg["rules"] = str(body.get("rules") or "").strip()[:4000]
    for k in ("topic", "mode", "order", "stop_when", "context_files"):
        if k in body:
            cfg[k] = body[k]
    for k in ("rounds", "max_rounds", "max_words", "timeout", "round_timeout"):
        if k in body:
            cfg[k] = int(body[k])
    cfg["pause_after_each_round"] = bool(body.get("pause_after_each_round", True))
    cfg["order"] = body.get("order") if body.get("order") in ("parallel", "sequential") else "sequential"
    cfg["host_turn"] = bool(body.get("host_turn", False)) and body.get("host", "human") == "human"
    cfg["auto"] = bool(body.get("auto", False))
    if cfg["auto"]:   # nothing waits for the host
        cfg["pause_after_each_round"] = False
        cfg["host_turn"] = False
    host = body.get("host", "human")
    cfg["host"] = {"type": "human"} if host == "human" else {"type": "ai", "agent": host}
    cfg["repo"]["push"] = bool(body.get("push", False))
    cfg["red"] = None
    if not cfg["topic"].strip():
        raise ValueError("Please enter a topic")
    if cfg["mode"] not in C.MODES:
        raise ValueError("Unknown mode")
    cfg["secretary"] = None   # chosen by the host when the discussion ends
    if host != "human" and host not in app["agents"]:
        raise ValueError(f"This agent is not configured: {host}")
    allowed = {f["path"] for f in list_context(app["repo"])}
    sid = body.get("continues")
    cfg["continues"] = None
    if sid and any(x["id"] == sid for x in list_sessions(app["repo"])):
        cfg["continues"] = sid
        allowed |= {session_file(app["repo"], sid, n) for n in ("minutes.md", "transcript.md")} - {None}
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
            if action == "background":
                p = m.by_token(parse_qs(url.query).get("token", [""])[0])
                if not p:
                    return self.send_text("Invalid token. Join the meeting first.", 403)
                return self.send_text(f"## Topic\n{m.cfg['topic']}\n\n## Background material\n"
                                      f"{getattr(m, 'ctx', '') or '(none)'}\n")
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
        if url.path == "/api/sessions":
            return self.send_json({"sessions": list_sessions(app["repo"])})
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
                p, err = m.join(text)
                if not p:
                    return self.send_text(err, 409)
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
