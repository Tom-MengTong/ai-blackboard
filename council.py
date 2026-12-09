#!/usr/bin/env python3
"""AI Blackboard: command-line scheduler.

The scheduler never asks a model to make decisions on its own behalf; it only runs the process:
  - a host (a human or any AI) controls the number of rounds, the pacing and the mode;
  - participants (Claude / GPT / Gemini ...) discuss anonymously on a shared blackboard;
  - a secretary (any model, in its own session, not a participant) writes the minutes,
    updates state.md and commits to git.
"""
import argparse
import concurrent.futures as cf
import copy
import datetime as dt
import json
import pathlib
import random
import re
import shutil
import subprocess
import sys
import tempfile

try:
    import yaml
except ImportError:  # the web version does not need YAML; only the CLI config does
    yaml = None


def need_yaml():
    if yaml is None:
        sys.exit("PyYAML is required: pip3 install pyyaml")


LABELS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
STATUS_RE = re.compile(r"@@\s*new_points\s*=\s*(yes|no)\s+agree\s*=\s*(yes|no)(?:\s+wrap\s*=\s*(yes|no))?", re.I)


def parse_status(text):
    """The status line's fields (None where missing)."""
    m = STATUS_RE.search(text or "")
    g = (lambda i: m.group(i).lower() if m and m.group(i) else None)
    return {"new_points": g(1), "agree": g(2), "wrap": g(3)}

MODES = {
    "brainstorm": "Brainstorm: everyone sees each other's messages; the goal is to generate more ideas",
    "cross_review": "Blind + cross-review: round 1 is answered independently, later rounds review each other anonymously",
    "red_blue": "Red vs. blue: red argues the case, blue attacks it",
    "step_review": "Step-by-step review: go through the proof in the background material step by step",
    "converge": "Converge: everyone states a final position and confidence",
}


def mode_name(mode):
    return MODES[mode].split(":")[0]


DEFAULT_AGENTS = {
    "claude": {"cmd": ["claude", "-p"]},  # prompt is passed on stdin
    "gpt": {"cmd": ["codex", "exec", "--skip-git-repo-check",
                    "--output-last-message", "{outfile}", "{prompt}"]},
    "gemini": {"cmd": ["gemini", "-p", "{prompt}"]},
}

DEFAULTS = {
    "topic": "",
    "context_files": ["state.md"],
    "participants": ["claude", "gpt", "gemini"],
    "host": {"type": "human"},
    "secretary": "claude",
    "mode": "cross_review",
    "rounds": 3,
    "max_rounds": 100,
    "order": "parallel",
    "max_words": 1000,
    "stop_when": ["consensus", "no_new_points", "wrap"],
    "pause_after_each_round": True,
    "red": None,
    "repo": {"path": ".", "board_dir": "board", "commit": True, "push": False},
    "timeout": 900,
    "agents": {},
}


# ---------------------------------------------------------------- calling models

class Agent:
    def __init__(self, name, spec, timeout, cwd, mock=False):
        self.name, self.timeout, self.cwd, self.mock = name, timeout, cwd, mock
        self.cmd = list(spec.get("cmd", []))
        if not self.cmd and not mock:
            raise ValueError(f"agent {name} has no cmd configured")

    def ask(self, prompt):
        if self.mock:
            return mock_reply(self.name, prompt)
        cmd = list(self.cmd)
        cmd[0] = shutil.which(cmd[0]) or cmd[0]
        outfile = None
        if any("{outfile}" in c for c in cmd):
            fd, outfile = tempfile.mkstemp(suffix=".txt")
            pathlib.Path(outfile).unlink(missing_ok=True)
            cmd = [c.replace("{outfile}", outfile) for c in cmd]
        stdin = prompt
        if any("{prompt}" in c for c in cmd):
            cmd = [c.replace("{prompt}", prompt) for c in cmd]
            stdin = None
        r = subprocess.run(cmd, input=stdin, capture_output=True, text=True,
                           encoding="utf-8", errors="replace",
                           timeout=self.timeout, cwd=self.cwd)
        if r.returncode != 0:
            raise RuntimeError(f"{self.name} exited with code {r.returncode}: {r.stderr.strip()[-500:]}")
        if outfile:
            p = pathlib.Path(outfile)
            text = p.read_text(encoding="utf-8") if p.exists() else r.stdout
            p.unlink(missing_ok=True)
            return text.strip()
        return r.stdout.strip()


def mock_reply(name, prompt):
    """Fake answers for testing the flow without calling real models."""
    if CONFIRM_REPLY in prompt:
        return "CONFIRMED"
    if "=====MINUTES=====" in prompt:
        return ("=====MINUTES=====\n# Minutes (mock)\n- Consensus: ...\n- Disagreements: ...\n"
                "=====STATE=====\n# State of results (mock)\n## Results\n- Lemma A: cross-reviewed\n"
                "## To formalize\n- Lemma A\n=====COMMIT=====\nboard: mock minutes")
    if '"action"' in prompt:
        return json.dumps({"action": "continue", "mode": None, "order": None,
                           "rounds_left": None, "message": "Please focus on step 3."})
    yes = lambda: random.choice(["yes", "no"])
    samples = [
        "I think step 3 is wrong: $a_n \\le b_n$ does not imply that $\\sum a_n$ converges; we also need $\\sum b_n < \\infty$.",
        "Let $f(n)=\\sum_{k=1}^{n} k^2$. By induction,\n$$f(n)=\\frac{n(n+1)(2n+1)}{6}.$$\nSo Lemma A holds.",
        "Counterexample: take $x_n = (-1)^n/\\sqrt{n}$. Then $\\sum x_n$ converges but $\\sum x_n^2$ diverges.",
        "I agree with Participant B's fix: adding a **monotone and bounded** assumption before step 3 is enough.",
    ]
    return f"({name}, mock) {random.choice(samples)}\n@@ new_points={yes()} agree={yes()} wrap={yes()}"


# ---------------------------------------------------------------- prompts

def round_task(mode, mode_round, me, red):
    if mode == "brainstorm":
        return ("Propose new ideas, angles, small examples or possible counterexamples. "
                "You may build on other people's ideas. Do not repeat what has already been said.")
    if mode == "cross_review":
        if mode_round == 1:
            return "Give your own complete answer or proof. You cannot see anyone else's answer."
        return ("Review each other participant's answer from the previous round: point to the exact step that "
                "is wrong (quote it), give a counterexample, or explicitly confirm it is correct. "
                "No vague overall judgments. Then give your revised answer.")
    if mode == "red_blue":
        if me == red:
            return ("You are RED. In the first round, give a complete argument. In later rounds, answer blue's "
                    "objections one by one: fix what you can, and say clearly what you cannot fix.")
        return ("You are BLUE. Attack red's argument: find gaps, counterexamples and unproven assumptions. "
                "Do not repair red's proof for them.")
    if mode == "step_review":
        return ("Review the proof in the background material step by step: list the steps you think are wrong "
                "and why, and respond to the issues other participants raised (agree or rebut, with reasons).")
    if mode == "converge":
        return ("This is the closing round. State your final position, the key reasons and your confidence (0-100%). "
                "Separate what is genuinely new from restatements of points already made. "
                "Then list what remains unresolved and exactly what is still missing to settle it.")
    raise ValueError(f"unknown mode {mode}")


def strip_status(text):
    return STATUS_RE.sub("", text).strip()


def render_history(entries, label_of, me):
    out, cur = [], None
    for e in entries:
        if e["round"] != cur:
            cur = e["round"]
            out.append(f"\n### Round {cur} ({mode_name(e['mode'])})")
        if e["speaker"] == "HOST":
            out.append(f"**Host**: {e['text']}")
        elif e["speaker"] == me:
            out.append(f"**You ({label_of[me]})**: {strip_status(e['text'])}")
        else:
            out.append(f"**{label_of[e['speaker']]}**: {strip_status(e['text'])}")
    return "\n\n".join(out) if out else "(nothing yet)"


def host_rules(cfg):
    """Meeting rules the host wrote when creating the meeting, as a prompt section (or nothing)."""
    rules = (cfg.get("rules") or "").strip()
    return f"## Meeting rules (set by the host; follow them)\n{rules}\n\n" if rules else ""


def build_prompt(cfg, ctx, me, label_of, rnd, mode, mode_round, visible, incremental=False, brief=False,
                 refetch=""):
    """brief: the participant already has the topic and background material from an earlier turn of this
    meeting, so they are not repeated (refetch is the command to get them again)."""
    others = ", ".join(v for k, v in label_of.items() if k != me) or "(none yet)"
    if incremental:
        history = ("## New since your last turn\n(You have already received everything said before this. "
                   "Do not restate points or gaps already raised: push them forward or show exactly where they fail.)\n"
                   + render_history(visible, label_of, me))
    else:
        history = "## Discussion so far\n" + render_history(visible, label_of, me)
    if brief:
        background = ("## Topic and background material\n"
                      "The same as in your first turn of this meeting, so they are not repeated here."
                      + (f" If you no longer have them, get them again with:\n{refetch}\n" if refetch else "\n"))
    else:
        background = f"## Topic\n{cfg['topic']}\n\n## Background material\n{ctx or '(none)'}\n"
    return f"""You are a participant in an AI discussion, code name "{label_of[me]}". The other participants are also AIs, and everyone is anonymous.
Code names in this meeting: you are {label_of[me]}; the others are {others}. Code names in earlier minutes or background material may belong to an earlier meeting.
This is a pure discussion: do not modify any files or perform any write actions. Output only your message.

{background}
## Current mode
{MODES[mode]}

## Your task in this round (round {rnd})
{round_task(mode, mode_round, me, cfg['red'])}

{host_rules(cfg)}## Rules
- Write in the same language as the topic.
- At most {cfg['max_words']} words. Get straight to the point, no pleasantries.
- Be specific: name the exact claim or step you mean; give examples, formulas or counterexamples where they apply.
- The last line must be exactly: @@ new_points=yes|no agree=yes|no wrap=yes|no
  (new_points: did you raise a new substantive point this round; agree: do you agree with the current main conclusion;
  wrap: has the discussion run its course, so it should move on to the closing round and the minutes.
  If all you have to say is that it should wrap up, keep the message to a line or two and set wrap=yes.)

{history}
"""


CONFIRM_REPLY = "Reply with exactly CONFIRMED if you have nothing to add"

SECRETARY_INTRO = ("You are the secretary of this discussion. You did not take part in it. "
                   "The transcript below uses the real model names.")
SECRETARY_INTRO_PARTICIPANT = (
    "The discussion is over and you have been chosen as its secretary. You took part in it as {me}. "
    "Be fair to every side, your own earlier messages included. Participants appear under their code names.")

SECRETARY_PROMPT = """{intro}
Write in the same language as the topic.

## Topic
{topic}

## state.md before the discussion
{state}

## Full transcript
{transcript}

Output exactly the three sections below, keeping the marker lines as they are:
=====MINUTES=====
Minutes: topic, each side's main points (say who), consensus reached, remaining disagreements, newly found gaps or counterexamples, next steps.
=====STATE=====
The complete updated state.md, including:
- a list of results or conclusions, each marked with a status that fits the topic
  (for mathematics: conjecture / sketch / disputed / numerically checked / cross-reviewed / refuted / verified in Lean;
  "verified in Lean" may only be kept where it already exists, the discussion cannot add it)
- open problems
- approaches that failed, and why
- for mathematics, a "## To formalize" section: results agreed on in this discussion that are worth sending to Lean
When in doubt, rate confidence lower rather than higher.
=====COMMIT=====
A one-line git commit message.
"""

AI_HOST_PROMPT = """You are the host of this discussion. You do not take part; you only decide how to run the next round.

## Topic
{topic}

## Available modes
{modes}

## Current settings
Mode {mode}, speaking order {order}, {done} rounds done, {left} rounds left, limit {cap} rounds.

## Transcript
{transcript}

Decide whether the discussion is still making progress, whether it has drifted off focus, and whether to change mode. Output only a JSON object, nothing else.
Write "message" in the same language as the topic.
{{"action": "continue or stop", "mode": null or a mode name, "order": null or "parallel"/"sequential",
 "rounds_left": null or an integer, "message": null or one sentence to everyone (the focus of the next round)}}
"""


# ---------------------------------------------------------------- host

def apply_decision(state, d, cfg):
    if d.get("mode") in MODES and d["mode"] != state["mode"]:
        state["mode"], state["mode_round"] = d["mode"], 0
    if d.get("order") in ("parallel", "sequential"):
        state["order"] = d["order"]
    if isinstance(d.get("rounds_left"), int):
        state["rounds_left"] = max(0, min(d["rounds_left"], cfg["max_rounds"] - state["done"]))
    if d.get("message"):
        state["host_msgs"].append(d["message"])
    if d.get("action") == "stop":
        state["rounds_left"] = 0


class HumanHost:
    HELP = ("[Enter] continue   s stop   m <mode> change mode   r <n> set rounds left\n"
            "o parallel|sequential speaking order   say <text> speak to everyone   modes list modes")

    def decide(self, state, cfg, transcript):
        print(f"\n--- Round {state['done']} finished (mode {state['mode']}, {state['rounds_left']} rounds left) ---")
        if state["rounds_left"] == 0:
            print("No rounds left: press Enter to end the discussion, or add rounds with r <n>.")
        print(self.HELP)
        d = {}
        while True:
            try:
                line = input("host> ").strip()
            except EOFError:
                line = ""
            if not line:
                return d
            cmd, _, arg = line.partition(" ")
            if cmd == "s":
                return {**d, "action": "stop"}
            if cmd == "m" and arg in MODES:
                d["mode"] = arg
            elif cmd == "r" and arg.isdigit():
                d["rounds_left"] = int(arg)
            elif cmd == "o" and arg in ("parallel", "sequential"):
                d["order"] = arg
            elif cmd == "say" and arg:
                d["message"] = (d.get("message", "") + "\n" + arg).strip()
            elif cmd == "modes":
                for k, v in MODES.items():
                    print(f"  {k:13s} {v}")
                continue
            else:
                print("Not understood. " + self.HELP)
                continue
            print("  Noted. Enter more commands, or press Enter to start the next round.")


class AIHost:
    def __init__(self, agent):
        self.agent = agent

    def decide(self, state, cfg, transcript):
        prompt = AI_HOST_PROMPT.format(
            topic=cfg["topic"], modes="\n".join(f"- {k}: {v}" for k, v in MODES.items()),
            mode=state["mode"], order=state["order"], done=state["done"],
            left=state["rounds_left"], cap=cfg["max_rounds"], transcript=transcript)
        try:
            raw = self.agent.ask(prompt)
            d = json.loads(re.search(r"\{.*\}", raw, re.S).group(0))
        except Exception as e:  # if the host fails, carry on as planned
            print(f"[AI host {self.agent.name} failed, continuing as planned: {e}]")
            return {}
        print(f"\n[AI host {self.agent.name}] {json.dumps(d, ensure_ascii=False)}")
        return d


# ---------------------------------------------------------------- meeting

def full_transcript(entries):
    out, cur = [], None
    for e in entries:
        if e["round"] != cur:
            cur = e["round"]
            out.append(f"\n## Round {cur} · {mode_name(e['mode'])}")
        out.append(f"### {'Host' if e['speaker'] == 'HOST' else e['speaker']}\n{e['text']}")
    return "\n\n".join(out)


def speak(agent, prompt):
    try:
        return agent.ask(prompt)
    except Exception as e:
        return f"(call failed: {e})"


def run_round(cfg, ctx, agents, label_of, entries, state):
    rnd, mode, mode_round = state["done"] + 1, state["mode"], state["mode_round"] + 1
    blind = mode == "cross_review" and mode_round == 1
    for msg in state["host_msgs"]:
        entries.append({"round": rnd, "mode": mode, "speaker": "HOST", "text": msg})
    state["host_msgs"] = []
    base = [e for e in entries if e["speaker"] == "HOST"] if blind else list(entries)
    names = list(cfg["participants"])
    results = {}

    def prompt_for(me, extra):
        return build_prompt(cfg, ctx, me, label_of, rnd, mode, mode_round, base + extra)

    if state["order"] == "parallel" or blind:
        with cf.ThreadPoolExecutor(len(names)) as ex:
            futs = {ex.submit(speak, agents[n], prompt_for(n, [])): n for n in names}
            for f in cf.as_completed(futs):
                n = futs[f]
                results[n] = f.result()
                print(f"\n=== {n} (Participant {label_of[n]}) ===\n{results[n]}", flush=True)
    else:
        random.shuffle(names)
        so_far = []
        for n in names:
            results[n] = speak(agents[n], prompt_for(n, so_far))
            print(f"\n=== {n} (Participant {label_of[n]}) ===\n{results[n]}", flush=True)
            so_far.append({"round": rnd, "mode": mode, "speaker": n, "text": results[n]})

    for n in cfg["participants"]:
        entries.append({"round": rnd, "mode": mode, "speaker": n, "text": results[n],
                        **parse_status(results[n])})
    state["done"], state["mode_round"] = rnd, mode_round
    state["rounds_left"] -= 1
    return [e for e in entries if e["round"] == rnd and e["speaker"] != "HOST"]


def should_stop(cfg, last, state):
    if state["mode"] == "cross_review" and state["mode_round"] == 1:
        return None  # never stop after the blind round
    if "wrap" in cfg["stop_when"] and all(e.get("wrap") == "yes" for e in last):
        return "everyone thinks the discussion can wrap up"
    if "consensus" in cfg["stop_when"] and all(e["agree"] == "yes" and e["new_points"] == "no" for e in last):
        return "all participants agree with the main conclusion and raised no new points"
    if "no_new_points" in cfg["stop_when"] and state["done"] > 1 and \
            all(e["new_points"] == "no" for e in last):
        return "no new points this round"
    return None


def git(repo, *args):
    r = subprocess.run(["git", *args], cwd=repo, capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
    if r.returncode != 0:
        print(f"[git {' '.join(args)} failed] {r.stderr.strip()}")
    return r.returncode == 0


def uses_shared_state(cfg):
    """Whether this meeting reads (and so may update) the board's shared board/state.md."""
    return "state.md" in cfg.get("context_files", [])


def secretary_prompt(cfg, board, entries, transcript=None, intro=None):
    state_path = board / "state.md"
    if not uses_shared_state(cfg):
        old_state = "(none: this meeting starts a fresh state of its own)"
    else:
        old_state = state_path.read_text(encoding="utf-8") if state_path.exists() else "(none yet)"
    return SECRETARY_PROMPT.format(intro=intro or SECRETARY_INTRO, topic=cfg["topic"], state=old_state,
                                   transcript=transcript or full_transcript(entries))


def apply_secretary_output(cfg, board, session_dir, raw, legend=""):
    """Write minutes.md and this meeting's state.md into the session folder (if the format is right);
    the shared board/state.md is replaced only when this meeting used it. Returns the commit message."""
    m = re.search(r"=====MINUTES=====(.*?)=====STATE=====(.*?)=====COMMIT=====(.*)", raw, re.S)
    if not m:
        print("[secretary output was not in the expected format: saved as minutes.md, state.md unchanged]")
        (session_dir / "minutes.md").write_text(raw + legend, encoding="utf-8")
        return f"board: {cfg['topic'][:40]} (minutes in unexpected format)"
    (session_dir / "minutes.md").write_text(m.group(1).strip() + "\n" + legend, encoding="utf-8")
    state = m.group(2).strip() + "\n"
    (session_dir / "state.md").write_text(state, encoding="utf-8")
    if uses_shared_state(cfg):
        (board / "state.md").write_text(state, encoding="utf-8")
    print(m.group(1).strip())
    commit = m.group(3).strip()
    return commit.splitlines()[0] if commit else "board: update"


def run_secretary(cfg, agent, board, session_dir, entries):
    print(f"\n[secretary {agent.name} is writing the minutes...]", flush=True)
    raw = speak(agent, secretary_prompt(cfg, board, entries))
    return apply_secretary_output(cfg, board, session_dir, raw)


def load_config(path, args):
    cfg = copy.deepcopy(DEFAULTS)
    if path:
        need_yaml()
        user = yaml.safe_load(pathlib.Path(path).read_text(encoding="utf-8")) or {}
        for k, v in user.items():
            if isinstance(v, dict) and isinstance(cfg.get(k), dict):
                cfg[k] = {**cfg[k], **v}
            else:
                cfg[k] = v
    for k in ("topic", "mode", "rounds", "order", "secretary"):
        if getattr(args, k, None) is not None:
            cfg[k] = getattr(args, k)
    if args.host:
        cfg["host"] = {"type": "human"} if args.host == "human" else {"type": "ai", "agent": args.host}
    if args.no_pause:
        cfg["pause_after_each_round"] = False
    if not cfg["topic"]:
        sys.exit("No topic: set topic in the config, or pass --topic")
    if cfg["mode"] not in MODES:
        sys.exit(f"Unknown mode {cfg['mode']}; choose from: {', '.join(MODES)}")
    cfg["red"] = cfg["red"] or cfg["participants"][0]
    return cfg


def slugify(text):
    return re.sub(r"[^\w\u4e00-\u9fff]+", "-", text)[:30].strip("-")


def main():
    ap = argparse.ArgumentParser(description="AI Blackboard (command line)")
    ap.add_argument("config", nargs="?", help="meeting config (YAML)")
    ap.add_argument("--topic")
    ap.add_argument("--mode", choices=list(MODES))
    ap.add_argument("--rounds", type=int)
    ap.add_argument("--order", choices=["parallel", "sequential"])
    ap.add_argument("--host", help="human, or an agent name (e.g. gpt)")
    ap.add_argument("--secretary", help="which agent acts as secretary")
    ap.add_argument("--no-pause", action="store_true", help="with a human host, do not pause after each round")
    ap.add_argument("--mock", action="store_true", help="use fake answers instead of real models")
    args = ap.parse_args()
    cfg = load_config(args.config, args)

    repo = pathlib.Path(cfg["repo"]["path"]).expanduser().resolve()
    board = repo / cfg["repo"]["board_dir"]
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    session_dir = board / "sessions" / f"{stamp}-{slugify(cfg['topic'])}"
    session_dir.mkdir(parents=True, exist_ok=True)
    need_yaml()
    (session_dir / "config.yaml").write_text(
        yaml.safe_dump({k: v for k, v in cfg.items() if k != "agents"},
                       allow_unicode=True, sort_keys=False), encoding="utf-8")

    specs = {**DEFAULT_AGENTS, **cfg["agents"]}
    needed = set(cfg["participants"]) | {cfg["secretary"]}
    if cfg["host"]["type"] == "ai":
        needed.add(cfg["host"]["agent"])
    missing = needed - specs.keys()
    if missing and not args.mock:
        sys.exit(f"These agents are not configured: {', '.join(missing)}")
    agents = {n: Agent(n, specs.get(n, {}), cfg["timeout"], str(repo), args.mock) for n in needed}

    ctx = "\n\n".join(
        f"### {f}\n{(board / f).read_text(encoding='utf-8')}"
        for f in cfg["context_files"] if (board / f).exists())

    labels = [f"Participant {x}" for x in LABELS[:len(cfg["participants"])]]
    random.shuffle(labels)
    label_of = dict(zip(cfg["participants"], labels))

    host = HumanHost() if cfg["host"]["type"] == "human" else AIHost(agents[cfg["host"]["agent"]])
    host_name = "human" if cfg["host"]["type"] == "human" else cfg["host"]["agent"]
    print(f"Topic: {cfg['topic']}\nParticipants: {', '.join(cfg['participants'])}   "
          f"Host: {host_name}   Secretary: {cfg['secretary']}\nRecords: {session_dir}")

    state = {"mode": cfg["mode"], "mode_round": 0, "order": cfg["order"], "done": 0,
             "rounds_left": cfg["rounds"], "host_msgs": []}
    entries = []
    try:
        while state["rounds_left"] > 0 and state["done"] < cfg["max_rounds"]:
            print(f"\n########## Round {state['done'] + 1} · {MODES[state['mode']]} ##########")
            last = run_round(cfg, ctx, agents, label_of, entries, state)
            (session_dir / "transcript.md").write_text(
                f"# {cfg['topic']}\n" + full_transcript(entries), encoding="utf-8")
            reason = should_stop(cfg, last, state)
            if reason:
                print(f"\n[Stop condition met: {reason}]")
                state["rounds_left"] = 0
            ask_host = cfg["host"]["type"] == "ai" or cfg["pause_after_each_round"]
            if ask_host and state["done"] < cfg["max_rounds"]:
                # the host sees the anonymized transcript so it cannot favor its own model
                apply_decision(state, host.decide(state, cfg, render_history(entries, label_of, None)), cfg)
    except KeyboardInterrupt:
        print("\n[Discussion interrupted by the host; handing over to the secretary]")

    if not any(e["speaker"] != "HOST" for e in entries):
        print("Nobody spoke; no minutes written.")
        return
    msg = run_secretary(cfg, agents[cfg["secretary"]], board, session_dir, entries)
    if cfg["repo"]["commit"] and (repo / ".git").exists():
        if git(repo, "add", str(board.relative_to(repo))) and git(repo, "commit", "-m", msg):
            print(f"\n[Committed: {msg}]")
            if cfg["repo"]["push"]:
                git(repo, "push")
    print(f"\nDone. Records and minutes are in {session_dir}")


if __name__ == "__main__":
    main()
