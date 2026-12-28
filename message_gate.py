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
          and when the person is out (`watch`) only the gap holds.
  DAILY   everything else. Kept for the daily message.

What is held is kept for the daily message, never dropped. The one exception is the same cause
again within `repeat_s`, for the apps that have no such limit of their own: the phone has had it.

Holding is only allowed when somebody will deliver it. The daily app signs in for its phones
every ten minutes (`sign_in`). A phone it has not signed in for gets every NOW, and when the app
has been away for AWAY_S its phones get every DAILY too.

A message counts as sent only when Home Assistant took it (`deliver` takes it back otherwise),
so an outage uses up nothing.

**A fault here means send.** A file that can't be read, a full disk, a stuck lock, a clock that
jumps: the phone gets one message too many, never one too few.

No AppDaemon imports, and every rule takes the time as an argument, so it can be tested.
"""

import contextlib
import fcntl
import hashlib
import json
import os
import stat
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
AWAY_S = 2 * HOUR
MAX_KEPT = 300  # different messages, a repeat only adds to the count; NOW may use twice that
MAX_TEXT = 1000
LOCK_WAIT_S = 1.0
SKEW_S = 5  # a message that waited for the lock sees newer ones: that is no clock set back

_undone = []  # changes that could not be written, made at the next message; a restart forgets them

SENT = "sent"
TOLD = "not sent: already told about this"
KEPT_DAILY = "kept: belongs in the daily message"
KEPT_FULL = "kept: only as a number, the list is full"
KEPT_GAP = "kept: too soon after the last one"
KEPT_HOUR = "kept: ceiling for the hour"
KEPT_DAY = "kept: ceiling for the day"
NO_DAILY = "sending: nobody delivers a daily message to this phone"
FAULT = "sending: the gate did not work"

# What deliver() answers
OUT_SENT, OUT_KEPT, OUT_TOLD, OUT_FAILED = "sent", "kept", "told", "failed"


def empty():
    return {"sent": [], "kept": {}, "overflow": {}, "phones": {}}


def _whole(state):
    """Every row as this file writes it. One damaged row would otherwise stop the pacing for good."""
    number = (int, float)

    def ok(row, texts, numbers):
        return all(isinstance(row[k], str) for k in texts) and all(isinstance(row[k], number) for k in numbers)
    return (all(ok(s, ("kind", "source", "target", "cause"), ("t", "watch")) for s in state["sent"])
            and all(ok(r, ("kind", "source", "target", "cause", "text"), ("n", "last")) for r in state["kept"].values())
            and all(isinstance(n, number) for d in ("overflow", "phones") for n in state[d].values()))


def _clean(state, now):
    """Forget what is older than a day, and what lies in the future (the clock was set back)."""
    state["sent"] = [s for s in state["sent"] if -SKEW_S <= now - s["t"] < DAY]


def _has_daily(state, target, now):
    return abs(now - state["phones"].get(target, float("-inf"))) < AWAY_S


def decide(state, kind, source, target, now, watch=False, cause=None, repeat_s=0):
    """(send, reason) for one message to one phone. Changes nothing.

    `watch`: it is night, or this person is out. Then somebody by the house matters more than a
    quiet phone, and only the gap holds, not the ceilings.
    """
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {KINDS}, got {kind!r}")
    if kind == ALARM:
        return True, SENT
    mine = [s for s in state["sent"] if s["kind"] == kind and s["target"] == target and -SKEW_S <= now - s["t"] < DAY]
    if any(s["source"] == source and s["cause"] == cause and now - s["t"] < repeat_s for s in mine):
        return False, TOLD
    if kind != CAMERA and not _has_daily(state, target, now):
        return True, NO_DAILY
    if kind == DAILY:
        return False, KEPT_DAILY
    gap = CAMERA_GAP_S if kind == CAMERA else GAP_S
    if any(s["source"] == source and now - s["t"] < gap for s in mine):
        return False, KEPT_GAP
    if watch:
        return True, SENT
    counted = [s for s in mine if not s["watch"]]
    per_hour, per_day = CEILING[kind]
    if sum(now - s["t"] < HOUR for s in counted) >= per_hour:
        return False, KEPT_HOUR
    if len(counted) >= per_day:
        return False, KEPT_DAY
    return True, SENT


def keep(state, source, cause, target, text, now, kind=DAILY, same=None):
    """Put one message in the daily list. False when there was no room for more than a number.

    A NOW or CAMERA message is known by its cause: "open 12 min" takes the place of "open 11 min".
    A DAILY one is known by its whole text, since "Trapphus 1" and "Trapphus 2" are two devices,
    or by `same` when the sender knows better which messages are one and the same.
    """
    text, cause = str(text), str(cause)
    known_by = same if same is not None else cause + (text if kind == DAILY else "")
    same = hashlib.sha256(known_by.encode("utf-8", "replace")).hexdigest()[:16]
    key = f"{target}|{source}|{kind}|{same}"
    row = state["kept"].get(key)
    if row is None:
        if len(state["kept"]) >= MAX_KEPT * (2 if kind == NOW else 1):
            state["overflow"][target] = state["overflow"].get(target, 0) + 1  # the daily message says how many
            return False
        row = state["kept"][key] = {"target": target, "source": source, "cause": cause, "kind": kind, "n": 0, "first": now}
    row.update(n=row["n"] + 1, last=now, text=text if len(text) <= MAX_TEXT else text[:MAX_TEXT] + " …")
    return True


def _lock(lock, wait):
    end = time.monotonic() + wait
    while True:
        try:
            return fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if time.monotonic() >= end:
                raise TimeoutError(f"the lock was taken for {wait} s") from None
            time.sleep(0.02)


@contextlib.contextmanager
def opened(path, wait=LOCK_WAIT_S):
    """The state, alone with it: read, handed out, and when it changed written back whole or not at all."""
    with open(path + ".lock", "w") as lock:
        _lock(lock, wait)
        before = None
        try:
            if not stat.S_ISREG(os.stat(path).st_mode):
                raise OSError(f"{path} is not a file")
            with open(path, encoding="utf-8") as f:
                before = f.read()
            state = json.loads(before)
            if not _whole(state):
                raise ValueError("wrong shape")
        except FileNotFoundError:
            state = empty()
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
            aside = f"{path}.broken-{time.time_ns()}"
            os.replace(path, aside)  # the next message starts afresh, and the daily app says so
            state = {**empty(), "damaged": aside}
        yield state
        after = json.dumps(state, ensure_ascii=False)
        if after != before:
            with open(path + ".new", "w", encoding="utf-8") as f:
                f.write(after)
                f.flush()
                os.fsync(f.fileno())
            os.replace(path + ".new", path)


def ask(kind, source, cause, target, text, now, watch=False, repeat_s=0, path=None, wait=LOCK_WAIT_S, same=None):
    """(send, reason). Remembers the answer. Never raises for anything but a wrong `kind`."""
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {KINDS}, got {kind!r}")
    if kind == ALARM:
        return True, SENT
    undone = []
    try:
        with opened(path or PATH, wait) as state:
            while _undone:  # taken while the file is ours, so that no other thread makes them too
                undone.append(_undone.pop(0))
                undone[-1](state)
            _clean(state, now)
            send, reason = decide(state, kind, source, target, now, watch, str(cause), repeat_s)
            if send:
                state["sent"].append({"t": now, "kind": kind, "source": source, "cause": str(cause),
                                      "target": target, "watch": bool(watch)})
            elif reason != TOLD and not keep(state, source, cause, target, text, now, kind, same):
                reason = KEPT_FULL
        return send, reason
    except Exception as e:
        _undone[:0] = undone  # not written
        return True, f"{FAULT} ({type(e).__name__}: {e})"


def was_told(result):
    """Did a notify call reach Home Assistant? None or success False: no. A timeout is on its
    way already, and sending it again would give the phone two."""
    if not isinstance(result, dict):
        return False
    return result.get("success") is not False or result.get("ad_status") == "TIMEOUT"


def deliver(app, kind, source, cause, target, text, call, watch=False, repeat_s=0, wait=LOCK_WAIT_S):
    """Ask, and when the answer is yes make the `call`. Returns (outcome, what the call answered).

    OUT_SENT    Home Assistant took it
    OUT_KEPT    it stands in the daily message
    OUT_TOLD    the phone has had this within repeat_s
    OUT_FAILED  the call was made and Home Assistant did not take it: nothing is counted

    An error in `call` goes on to the app, as without the gate, and nothing is counted then either.
    """
    now = time.time()
    try:
        send, reason = ask(kind, source, cause, target, text, now, watch, repeat_s, wait=wait)
        if reason != SENT:
            app.log(f"[GATE] {source}/{cause} to {target}: {reason}. {text}",
                    level="WARNING" if reason.startswith(FAULT) else "INFO")
    except Exception:
        send, reason = True, FAULT
    if not send:
        return (OUT_TOLD if reason == TOLD else OUT_KEPT), None
    try:
        answer = call()
    except Exception:
        _settle(kind, source, cause, target, now, False, wait)
        raise
    ok = was_told(answer) or hasattr(answer, "__await__")  # an async app gets its answer later
    _settle(kind, source, cause, target, now, ok, wait)
    return (OUT_SENT if ok else OUT_FAILED), answer


def hold(source, cause, target, text, kind=CAMERA, wait=LOCK_WAIT_S):
    """Into the daily message without asking: the app has decided that this is not for now. Can raise.
    False: nobody will deliver it, or only as a number."""
    now = time.time()
    with opened(PATH, wait) as state:
        kept = keep(state, source, cause, target, text, now, kind)
        return kept and _has_daily(state, target, now)


def _settle(kind, source, cause, target, now, ok, wait):
    """After the call. It failed: take back what `ask` noted at `now`, if it could note it. It went: it need not stand in the daily message."""
    if kind == ALARM:
        return

    def went(state):
        for key in [k for k, r in state["kept"].items()
                    if r["kind"] == NOW and (r["source"], r["cause"], r["target"]) == (source, str(cause), target)]:
            del state["kept"][key]

    def failed(state):
        for i, s in enumerate(state["sent"]):
            if (s["t"], s["source"], s["target"]) == (now, source, target):  # `over` can have changed the cause
                del state["sent"][i]
                return

    try:
        with opened(PATH, wait) as state:
            (went if ok else failed)(state)
    except Exception:
        if not ok:  # or the next look would say "already told"
            _undone.append(failed)
        # It went: at worst it stands in the daily message as well.


def over(source, part, wait=LOCK_WAIT_S):
    """`part` of a cause ("Balcony" in "Balcony, Front door") has ended: the next time is news, not a
    repeat. What is left ("Front door") has been told. The ceilings still count it."""

    def ended(state):
        for s in state["sent"]:
            if s["source"] == source:
                s["cause"] = f", {s['cause']}, ".replace(f", {part}, ", ", ", 1)[2:-2]

    try:
        with opened(PATH, wait) as state:
            ended(state)
    except Exception:
        _undone.append(ended)


def passed(source, causes, wait=LOCK_WAIT_S):
    """What was held back about these causes is no longer so: the daily message need not tell it."""

    def drop(state):
        for key in [k for k, r in state["kept"].items()
                    if r["kind"] == NOW and r["source"] == source and r["cause"] in causes]:
            del state["kept"][key]

    try:
        with opened(PATH, wait) as state:
            drop(state)
    except Exception:
        _undone.append(drop)


def sign_in(targets, now, path=None):
    """The daily app delivers to these phones. Returns the name of a damaged file, if one was put aside."""
    with opened(path or PATH) as state:
        state["phones"] = dict.fromkeys(targets, now)
        return state.pop("damaged", None)


def snapshot(target, path=None):
    """What is kept for one phone, as {key: row}, and how many messages had no room."""
    with opened(path or PATH) as state:
        return ({k: dict(r) for k, r in state["kept"].items() if r["target"] == target},
                state["overflow"].get(target, 0))


def told(rows, overflow, target, path=None):
    """The phone has these: take them off the list. What came in the meantime stays."""
    with opened(path or PATH) as state:
        for key, row in rows.items():
            now_kept = state["kept"].get(key)
            if now_kept is None:
                continue
            now_kept["n"] -= row["n"]
            if now_kept["n"] <= 0:
                del state["kept"][key]
        left = state["overflow"].get(target, 0) - overflow
        state["overflow"] = {**{t: n for t, n in state["overflow"].items() if t != target}, **({target: left} if left > 0 else {})}
