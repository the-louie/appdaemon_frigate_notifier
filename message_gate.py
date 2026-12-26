"""Send now, or keep for the daily message? One answer for every app that writes to a phone.

Shared by the apps the same way as notification_policy.py: the same file lies in each app's
folder. That file decides per app and cause. This one decides for the whole house, so its
memory is one file on disk that all apps use.

Four kinds of message:

  ALARM   fire, water, burglary. Always sent. Never counted, never held.
  NOW     somebody should act now: a door left open, a stopped app. Sent, but one source must
          leave GAP_S between two different messages, and there is a ceiling for the house.
  CAMERA  a person was seen. Sent, with CAMERA_GAP_S per camera and a ceiling of its own, so
          that a busy evening in the garden can't use up the room for an open door. At night
          and when nobody is home (`watch`) only the gap holds.
  DAILY   everything else. Kept for the daily message.

What is held is always kept for the daily message, never dropped. The one exception is the
same cause again within `repeat_s`, for the apps that have no such limit of their own: the
phone has had that message already.

**A fault here means send.** A file that can't be read, a full disk, a clock that jumps: the
phone gets one message too many, never one too few.

No AppDaemon imports, and the time is always passed in, so every rule can be tested.
"""

import contextlib
import fcntl
import json
import os
import time

ALARM, NOW, CAMERA, DAILY = "alarm", "now", "camera", "daily"
KINDS = (ALARM, NOW, CAMERA, DAILY)

PATH = "/conf/message_gate.json"
HOUR = 3600
DAY = 24 * HOUR

GAP_S = 60
CAMERA_GAP_S = 600
# kind: (at most in one hour, at most in 24 hours), per phone
CEILING = {NOW: (6, 20), CAMERA: (4, 15)}
MAX_KEPT = 300  # different causes, not messages: a repeat only adds to the count
MAX_TEXT = 500

SENT = "sent"
TOLD = "not sent: already told about this"
KEPT_DAILY = "kept: belongs in the daily message"
KEPT_GAP = "kept: too soon after the last one"
KEPT_HOUR = "kept: ceiling for the hour"
KEPT_DAY = "kept: ceiling for the day"
FAULT = "sent: the gate did not work"


def empty():
    return {"sent": [], "kept": {}, "overflow": 0}


def _whole(state):
    """Every row as this file writes it. One damaged row would otherwise stop the pacing for good."""
    number = (int, float)
    return (isinstance(state["overflow"], int)
            and all(isinstance(s["t"], number) and isinstance(s["kind"], str) and isinstance(s["source"], str)
                    and isinstance(s["target"], str) and isinstance(s["cause"], str) for s in state["sent"])
            and all(isinstance(r["n"], int) and isinstance(r["last"], number) and isinstance(r["text"], str)
                    and isinstance(r["target"], str) and isinstance(r["source"], str) and isinstance(r["cause"], str)
                    for r in state["kept"].values()))


def _clean(state, now):
    """Forget what is older than a day, and what lies in the future (the clock was set back)."""
    state["sent"] = [s for s in state["sent"] if 0 <= now - s["t"] < DAY]


def decide(state, kind, source, target, now, watch=False, cause=None, repeat_s=0):
    """(send, reason) for one message to one phone. Changes nothing.

    `watch`: it is night, or nobody is home. Then somebody by the house matters more than a
    quiet phone, and only the gap holds, not the ceilings.
    """
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {KINDS}, got {kind!r}")
    if kind == ALARM:
        return True, SENT
    if kind == DAILY:
        return False, KEPT_DAILY
    mine = [s for s in state["sent"] if s["kind"] == kind and s["target"] == target and 0 <= now - s["t"] < DAY]
    if any(s["source"] == source and s["cause"] == cause and now - s["t"] < repeat_s for s in mine):
        return False, TOLD
    gap = CAMERA_GAP_S if kind == CAMERA else GAP_S
    if any(s["source"] == source and now - s["t"] < gap for s in mine):
        return False, KEPT_GAP
    if watch:
        return True, SENT
    per_hour, per_day = CEILING[kind]
    if sum(now - s["t"] < HOUR for s in mine) >= per_hour:
        return False, KEPT_HOUR
    if len(mine) >= per_day:
        return False, KEPT_DAY
    return True, SENT


def keep(state, source, cause, target, text, now):
    """Put one message in the daily list. The same cause again raises its count."""
    key = f"{target}|{source}|{cause}"
    row = state["kept"].get(key)
    if row is None:
        if len(state["kept"]) >= MAX_KEPT:
            state["overflow"] += 1  # the daily message says how many it can't name
            return
        row = state["kept"][key] = {"target": target, "source": source, "cause": cause, "n": 0, "first": now}
    row.update(n=row["n"] + 1, last=now, text=str(text)[:MAX_TEXT])


@contextlib.contextmanager
def opened(path):
    """The state, alone with it: read, handed out, written back whole or not at all."""
    with open(path + ".lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            with open(path) as f:
                state = json.load(f)
            if not _whole(state):
                raise ValueError("wrong shape")
        except FileNotFoundError:
            state = empty()
        except (ValueError, KeyError, TypeError, AttributeError):
            os.replace(path, path + ".broken")  # kept for a look, and the next message starts afresh
            state = empty()
        yield state
        with open(path + ".new", "w") as f:
            json.dump(state, f, ensure_ascii=False)
        os.replace(path + ".new", path)


def ask(kind, source, cause, target, text, now, watch=False, repeat_s=0, path=PATH):
    """(send, reason). Remembers the answer. Never raises for anything but a wrong `kind`."""
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {KINDS}, got {kind!r}")
    if kind == ALARM:
        return True, SENT
    try:
        with opened(path) as state:
            _clean(state, now)
            send, reason = decide(state, kind, source, target, now, watch, str(cause), repeat_s)
            if send:
                state["sent"].append({"t": now, "kind": kind, "source": source,
                                      "cause": str(cause), "target": target})
            elif reason != TOLD:
                keep(state, source, cause, target, text, now)
        return send, reason
    except Exception as e:
        return True, f"{FAULT} ({type(e).__name__}: {e})"


def was_told(result):
    """Did a notify call reach Home Assistant? None or success False: no. A timeout is on its
    way already, and sending it again would give the phone two."""
    if not isinstance(result, dict):
        return False
    return result.get("success") is not False or result.get("ad_status") == "TIMEOUT"


def passes(app, kind, source, cause, target, text, watch=False, repeat_s=0, path=None):
    """The one line an app needs: may this message go now? Says in the app's log why not."""
    try:
        send, reason = ask(kind, source, cause, target, text, time.time(), watch, repeat_s, path or PATH)
        if not send or reason != SENT:
            app.log(f"[GATE] {source}/{cause} to {target}: {reason}", level="INFO" if not send else "WARNING")
        return send
    except Exception:
        return True


def not_told(source, cause, target, path=None):
    """The message never got through: the next one about it is not a repeat."""
    try:
        with opened(path or PATH) as state:
            for i in range(len(state["sent"]) - 1, -1, -1):
                s = state["sent"][i]
                if (s["source"], s["cause"], s["target"]) == (source, str(cause), target):
                    del state["sent"][i]
                    return
    except Exception:
        return  # then it is told again when repeat_s has gone


def snapshot(target, path=PATH):
    """What is kept for one phone, as {key: row}, and how many causes had no room."""
    with opened(path) as state:
        return {k: dict(r) for k, r in state["kept"].items() if r["target"] == target}, state["overflow"]


def told(rows, overflow, path=PATH):
    """The phone has these: take them off the list. What came in the meantime stays."""
    with opened(path) as state:
        for key, row in rows.items():
            now_kept = state["kept"].get(key)
            if now_kept is None:
                continue
            now_kept["n"] -= row["n"]
            if now_kept["n"] <= 0:
                del state["kept"][key]
        state["overflow"] = max(0, state["overflow"] - overflow)
