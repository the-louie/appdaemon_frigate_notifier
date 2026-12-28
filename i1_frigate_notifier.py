"""
Frigate Notification App for AppDaemon

Copyright (c) 2025 the_louie
All rights reserved.

This app listens to Frigate MQTT events and sends notifications to configured users
when motion is detected. It supports zone filtering, cooldown periods, snapshot
image downloads, and face detection. Notifications include image attachments and
action links to view the corresponding video clips. When face detection is enabled
and a known person is recognized, their name will be included in the notification title.

Configuration:
  frigate_notify:
    module: i1_frigate_notifier
    class: FrigateNotification
    mqtt_topic: "frigate/events"
    frigate_url: "https://frigate.example.com/api/events"
    ext_domain: "https://your-domain.com"
    snapshot_dir: "/path/to/snapshots"
    only_zones: true
    face_detection_enabled: true
    face_detection_threshold: 0.7
    persons:
      - name: user1
        notify: mobile_app_device
        labels: ["person", "car"]
        cooldown: 120
    cam_icons:
      camera1: "mdi:doorbell-video"
      camera2: "mdi:car-estate"
"""

import hashlib
import json
import math
import os
import re
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import appdaemon.plugins.hass.hassapi as hass

import irisone_bus
import jpeg_check
import message_gate
import notification_policy as policy

# Characters permitted in an MQTT-supplied value before it may touch a path or a
# URL. See SEC-1 in CODEREVIEW-20260829-APDPAMON.frigate.md: `camera` and
# `event_id` arrive from the broker and were interpolated straight into
# `snapshot_dir / camera / ...` and into the outbound Frigate URL. pathlib does
# not normalise `..`, so `camera="../../../../etc/cron.d"` resolved outside the
# snapshot directory at mkdir time. Reproduced, not theorised.
_SAFE_PATH_COMPONENT = re.compile(r"^[A-Za-z0-9._-]+$")

# Extensions the cleanup routine will delete from snapshot_dir.
#
# IMAGES ONLY BY DEFAULT, and that is deliberate.
#
# The original code globbed "*.jpg", so video was never swept and 16.2 GB of
# .mp4 accumulated. That looked like a bug and was briefly "fixed" by adding
# video to this set -- which would have deleted the lot on the next daily run.
# The owner keeps those clips as records. Measured 2026-09-02: 1746 jpg for
# 0.3 GB, 1747 mp4 for 16.2 GB.
#
# CORRECTED AGAIN, same day: the retention is TEN YEARS FOR BOTH. Images were
# on 30 days -- a default nobody had revisited -- while Frigate's own snapshot
# retention next door is `retain.objects.person: 3600`, deliberately ten years.
# Splitting images from video was the right structure and the wrong numbers.
#
# RETENTION_DAYS below is that ten years, and it is the default for images and
# for video alike. Video additionally honours None as "never delete".
#
# The size problem those files caused was that they sat inside Home Assistant's
# config directory and therefore inside every backup (H-09). That is fixed by
# where they are mounted, not by deleting them.
#
# An allowlist rather than "delete everything older than N days", because
# snapshot_dir is a shared bind mount and a stray unlink is not recoverable.
CLEANUP_EXTENSIONS = frozenset({".jpg", ".jpeg", ".png", ".gif"})
VIDEO_EXTENSIONS = frozenset({".mp4", ".webm", ".mkv"})

# Ten years, matching Frigate's `snapshots.retain.objects.person: 3600`. This is
# a deliberate figure, not a placeholder -- do not "tidy" it downward.
RETENTION_DAYS = 3650



def is_safe_path_component(value: Any) -> bool:
    """True if `value` is safe to use as a single path component.

    The allowlist alone is NOT sufficient, and this is the trap: '.' and '..'
    consist entirely of permitted characters, so `^[A-Za-z0-9._-]+$` admits
    them. A `camera` of ".." still escapes one directory level. Both are
    rejected explicitly.

    Anything containing a separator ('/', '\\') fails the pattern outright,
    which is what stops the multi-level traversals.
    """
    if not isinstance(value, str) or not value:
        return False
    if value in (".", ".."):
        return False
    return bool(_SAFE_PATH_COMPONENT.match(value))


class MediaInvalid(Exception):
    """A downloaded body is not a usable image, with the structural reason why.

    Distinct from a transport error so the retry logic can tell a deterministic
    verdict from one worth asking again about -- see jpeg_check.is_transient.
    """

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


# Seconds after the first failure. The last one ends it: then the alert goes to the daily message.
RETRY_AFTER = (20, 60, 180, 600)
# After the apps have been started again, because Home Assistant came back.
RETRY_AFTER_START = 5
# Asking Frigate what happened while the app was stopped: when, how far back, how many events.
ASK_AFTER = (0, 20, 60)
LONGEST_BACK = 24 * 3600
MOST_EVENTS = 100
# What came by MQTT while AppDaemon was stopping the app may have been lost too.
STOP_TAKES_S = 5
# What a job may need to finish when the app is stopped. AppDaemon gives all apps 3 s together.
JOBS_END_S = 1.5


class _Memory:
    """What has to outlive the app object.

    AppDaemon stops every app when Home Assistant goes away, and makes them anew when it is back.
    An alert that waits for exactly that moment would be gone if it lay in the app.
    When AppDaemon itself is restarted this is gone too: then the app reads what `terminate` saved.
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.events = {}    # event_id -> see FrigateNotification._entry
        self.cooldown = {}  # "phone/camera" -> time
        self.waiting = {}   # (event_id, phone) -> an alert that Home Assistant did not take, see _wait
        self.stopped = None  # when the app was stopped, until Frigate has said what happened since


# Of each event, what is saved for the next AppDaemon.
SAVED = ("face", "first_ts", "recipients", "phones", "retracted")


def _number(value) -> float:
    """The value, when it is a number that can be reckoned with. Raises for text, null and NaN."""
    if not math.isfinite(value):
        raise ValueError(f"not a time: {value}")
    return value


def _new_entry() -> Dict[str, Any]:
    return {"face": None, "first_ts": time.time(), "recipients": [], "phones": {}, "latest": None, "next": None, "busy": False}


# app name -> _Memory. The module is loaded again at each start, in the same namespace: keep what is there.
MEMORY = globals().get("MEMORY", {})


class FrigateNotification(hass.Hass):
    """AppDaemon app for sending Frigate motion notifications."""

    # Constants
    MAX_CACHE_SIZE = 1000
    MAX_NOTIFIED_EVENTS = 1000
    # MIN_FILE_SIZE_BYTES is gone. A size threshold cannot tell a small valid
    # image from a truncated one, and on doorbell_cam -- 640x360, 20-45 KB --
    # it was rejecting complete pictures. jpeg_check does it structurally.

    def initialize(self) -> None:
        """Initialize the Frigate notification app."""
        # A-71.5: an older shared module winning AppDaemon's import path must stop
        # the app here, where the watchdog sees it, not at the first camera event.
        if not hasattr(policy, "should_notify") or not hasattr(irisone_bus, "presence_for_target"):
            raise RuntimeError(f"stale shared module on the import path: "
                               f"{policy.__file__}, {irisone_bus.__file__}")
        self.state_file = self.args.get("state_file") or f"/conf/frigate_notifier_{self.name}.json"
        saved = self._read_saved()
        self.memory = memory = MEMORY.setdefault(self.name, saved or _Memory())
        self.msg_cooldown = memory.cooldown
        self.person_configs = []
        self.media_timeout = self.args.get("media_timeout", 15)
        self.processing_thread = None
        self.shutdown_event = threading.Event()
        self.executor = ThreadPoolExecutor(max_workers=3, thread_name_prefix="FrigateNotifier")
        self.file_cache = {}
        self.cache_lock = threading.Lock()

        # What each phone has had of each event, see _entry.
        self.notified_events = memory.events
        self.notification_lock = memory.lock
        self.waiting = memory.waiting

        self._load_config()
        self._setup_mqtt()

        # Home Assistant is back, if this start is because it was away.
        with self.notification_lock:
            for row in self.waiting.values():
                row["due"] = min(row["due"], time.monotonic() + RETRY_AFTER_START)

        # Start processing thread
        self.processing_thread = threading.Thread(
            target=self._event_processing_worker, name="EventProcessor", daemon=True
        )
        self.processing_thread.start()
        if memory.stopped is not None:
            self.executor.submit(self._catch_up)

        # Schedule periodic tasks
        now = self.get_now()
        self.run_every(self._cleanup_old_files, now, 24 * 60 * 60)
        self.run_every(self._cleanup_cache, now, 6 * 60 * 60)
        self.run_every(self._cleanup_notified_events, now, 60 * 60)
        self._forget_saved()  # last: a start that fails leaves it for the next one

    def terminate(self) -> None:
        """AppDaemon stops the app. Its thread must end, or it would go on beside the next one's."""
        self.shutdown_event.set()
        for _ in range(int(JOBS_END_S / 0.05)):  # an alert on its way is noted as told, or it would come again
            with self.notification_lock:
                if not any(entry["busy"] for entry in self.notified_events.values()):
                    break
            time.sleep(0.05)
        with self.notification_lock:
            if self.memory.stopped is None:  # else the last start has not caught up yet
                self.memory.stopped = time.time()
            waiting = [f"{event_id} to {phone}" for event_id, phone in self.waiting]
            # The alerts that are not told yet are not saved: Frigate is asked from the oldest of them.
            in_use = {event_id for event_id, _ in self.waiting}
            since = min([self.memory.stopped, *(self._began(entry) for event_id, entry in self.notified_events.items()
                                                if entry["busy"] or event_id in in_use)])
            state = json.dumps({"stopped": since, "cooldown": self.msg_cooldown, "events": {
                event_id: {k: entry[k] for k in SAVED if k in entry} for event_id, entry in self.notified_events.items()}})
        if waiting:
            self.log(f"Stopped with alerts that are not told yet: {', '.join(waiting)}", level="WARNING")
        try:
            with open(self.state_file + ".new", "w", encoding="utf-8") as f:
                f.write(state)
            os.replace(self.state_file + ".new", self.state_file)
        except OSError as e:
            self.log(f"Could not save what has been told ({e}). If AppDaemon itself restarts now, what happens "
                     f"meanwhile is not told", level="WARNING")

    @staticmethod
    def _began(entry) -> float:
        """When the event began. One that was read from Frigate's list is older than the app's note of it."""
        latest = entry["latest"]
        return min(entry["first_ts"], latest["timestamp"].timestamp()) if latest else entry["first_ts"]

    def _read_saved(self) -> Optional[_Memory]:
        """What the last `terminate` saved. None when there is nothing, as after a crash."""
        try:
            with open(self.state_file, encoding="utf-8") as f:
                state = json.load(f)
            if not os.access(os.path.dirname(self.state_file), os.W_OK):
                raise OSError("the folder is read-only, so it would be read at every start")
            memory, now = _Memory(), time.time()
            memory.stopped = _number(state["stopped"])
            if memory.stopped > now:
                self.log("The clock was set back while the app was stopped. What happened before that is not told", level="WARNING")
                memory.stopped = now
            memory.cooldown = {key: _number(at) for key, at in state["cooldown"].items()}
            for event_id, saved in state["events"].items():
                _number(saved["first_ts"]), saved["recipients"].index
                for had in saved["phones"].values():
                    had["face"], had["has"], _number(had["score"]), _number(had["updates"])
                memory.events[event_id] = {**_new_entry(), **{k: saved[k] for k in SAVED if k in saved}}
            return memory
        except FileNotFoundError:
            return None
        except Exception as e:
            self.log(f"Could not read what had been told before the restart ({type(e).__name__}: {e}). "
                     f"What happened meanwhile is not told", level="ERROR")
            return None

    def _forget_saved(self) -> None:
        """An old file must not come back after a crash: what was told since is not in it."""
        try:
            os.remove(self.state_file)
        except FileNotFoundError:
            pass
        except OSError as e:
            self.log(f"Could not remove {self.state_file} ({e}). After a crash old alerts can come again", level="WARNING")

    def _catch_up(self) -> None:
        try:
            self._ask_what_was_missed()
        except Exception as e:
            self._log_error("Failed to catch up with Frigate", e)

    def _caught_up(self) -> bool:
        """The time of the stop is used up. Not when the app was stopped again: the next start needs it."""
        with self.notification_lock:
            if self.shutdown_event.is_set():
                return False
            self.memory.stopped = None
            return True

    def _ask_what_was_missed(self) -> None:
        """Tell what Frigate saw while the app was stopped. MQTT does not repeat it."""
        stopped = self.memory.stopped
        if stopped is None:
            return
        since = max(stopped, time.time() - LONGEST_BACK)
        if since > stopped:
            self.log(f"Stopped for more than {LONGEST_BACK // 3600} h, what came before that is not told", level="WARNING")
        # An event that had begun already may have ended in the meantime.
        url = f"{self.frigate_url}?after={since - 3600:.0f}&limit={MOST_EVENTS}&include_thumbnails=0"
        why = None
        for wait in ASK_AFTER:
            if self.shutdown_event.wait(wait):
                return  # stopped again: the next start asks, from the same time
            try:
                with urllib.request.urlopen(url, timeout=self.connection_timeout) as response:
                    found = json.load(response)
                if not isinstance(found, list):
                    raise ValueError("not a list")
                break
            except Exception as e:
                why = f"{type(e).__name__}: {e}"
        else:
            if not self._caught_up():
                return
            self.log(f"Frigate did not say what happened while the app was stopped, since "
                     f"{datetime.fromtimestamp(since, tz=self.get_now().tzinfo):%H:%M:%S} ({why}). Nobody was told", level="ERROR")
            return

        told = 0
        # The newest first: it becomes the alert, and the gate keeps the camera's others for the daily message.
        events = [e for e in found if isinstance(e, dict) and isinstance(e.get("start_time"), (int, float))]
        for event in sorted(events, key=lambda e: e["start_time"], reverse=True):
            if self.shutdown_event.is_set():
                return  # stopped again: the next start asks for the rest
            try:
                event_data = self._missed(event, since)
                entry = self._offer(event_data) if event_data else None
                if entry is not None:
                    told += 1
                    self._work(entry)  # here, one after the other: the order decides who is the alert
            except Exception as e:
                self._log_error("Failed to read an event from Frigate's list", e)
        if not self._caught_up():
            return
        self.log(f"Started again after {time.time() - since:.0f} s: {told} event(s) from Frigate in the meantime")
        if len(found) >= MOST_EVENTS:
            self.log(f"Frigate had more than {MOST_EVENTS} events, the oldest are not told", level="WARNING")

    def _missed(self, event: Dict[str, Any], since: float) -> Optional[Dict[str, Any]]:
        """An event from Frigate's list as from MQTT, or None when it needs no alert now."""
        data = event.get("data") or {}
        name = event.get("sub_label")
        event_data = self._extract_event_data({
            "type": "end" if event.get("end_time") else "update",
            "after": {**event, "entered_zones": event.get("zones") or [],
                      "top_score": data.get("top_score") or event.get("top_score") or 0.0,
                      "sub_label": [name, data.get("sub_label_score") or 0] if name else None}})
        if not event_data or event_data["false_positive"]:
            return None
        # What the app knew before the stop is in `notified_events`, and is not news. A person can have
        # come before the stop and walked into the zone after it, so the beginning decides nothing.
        if event.get("end_time") and event["end_time"] < since - STOP_TAKES_S:
            return None
        if (not self._event_type_wanted(event_data) or not self._zones_satisfied(event_data)
                or not self._has_potential_recipients(event_data)):
            return None
        event_data["timestamp"] = datetime.fromtimestamp(event["start_time"], tz=self.get_now().tzinfo)
        event_data["missed"] = True
        return event_data

    def _load_config(self) -> None:
        """Load and validate configuration parameters."""
        # Validate and set required parameters
        required_params = ["frigate_url", "ext_domain"]
        for param_name in required_params:
            if not (value := self.args.get(param_name)):
                self.log(f"ERROR: {param_name} is required", level="ERROR")
                raise ValueError(f"Required parameter {param_name} is missing")
            setattr(self, param_name, value)

        # Load optional parameters with defaults
        self.mqtt_topic = self.args.get("mqtt_topic", "frigate/events")
        self.only_zones = self.args.get("only_zones", False)

        # When to notify, per camera. Default `end`, which is exactly today's
        # behaviour, so this ships inert everywhere it is not switched on.
        #
        # Frigate emits `end` when the object is GONE. For a doorbell that means
        # the alert arrives after the visitor has given up and walked away --
        # the opposite of what it is for. `new` fires as the event opens.
        #
        # Per camera rather than global on purpose. `new` on twelve cameras is a
        # different product; `new` on the doorbell is the fix. It is also the
        # cheapest possible revert: a config edit, not a deploy.
        # How much better a later message has to be before the notification is
        # re-sent. Frigate emits `update` continuously while an object is in
        # frame, so re-sending on every one would turn one visitor into a
        # stream -- the alert has to earn its second appearance.
        self.max_notification_updates = self.args.get("max_notification_updates", 2)
        # T-61: withdraw an early alert Frigate later calls a false positive.
        # Never after a face was named, and never once the alert is old enough
        # that someone may have acted on it.
        self.retract_false_positives = bool(
            self.args.get("retract_false_positives", True))
        self.retract_within = float(self.args.get("retract_within", 120))
        self.score_improvement = float(self.args.get("score_improvement", 0.15))

        self.notify_on = self.args.get("notify_on", {})
        self.default_notify_on = self.args.get("default_notify_on", "end")
        self.cam_icons = self.args.get("cam_icons", {})
        self.max_file_age_days = self.args.get("max_file_age_days", RETENTION_DAYS)

        # Same ten years for video. Explicit null in the yaml means never delete.
        self.max_video_age_days = self.args.get("max_video_age_days", RETENTION_DAYS)
        self.cleanup_extensions = frozenset(
            self.args.get("cleanup_extensions") or CLEANUP_EXTENSIONS
        )
        self.video_extensions = frozenset(
            self.args.get("video_extensions") or VIDEO_EXTENSIONS
        )
        self.cache_ttl_hours = self.args.get("cache_ttl_hours", 24)
        self.connection_timeout = self.args.get("connection_timeout", 30)

        # How the phone fetches the snapshot. See H-09, and the correction it needed.
        #
        # Snapshots used to live under <config>/www and be served from the
        # unauthenticated /local/ -- convenient, and inside every backup, which
        # is what made backups 19.5 GB and stopped the offsite copy running at
        # all.
        #
        # Moving them to /media fixed the backups and broke the images. /media
        # requires authentication -- verified, 401 anonymously -- and the
        # companion app does NOT authenticate it. Notifications arrived with a
        # blank image and nothing errored anywhere. A full day of alerts went
        # out with no picture before anyone noticed. Measured 2026-09-01.
        #
        # Frigate's HA integration serves snapshots for notifications at
        #   /api/frigate/<client_id>/notifications/<event_id>/snapshot.jpg
        # UNAUTHENTICATED, by design -- that is what makes it usable from a
        # phone notification. `frigate` is the default client_id and matches
        # the video action URI below, which has always used this path.
        self.frigate_client_id = self.args.get("frigate_client_id", "frigate")

        # Face detection configuration
        self.face_detection_enabled = self.args.get("face_detection_enabled", True)
        threshold = self.args.get("face_detection_threshold", 0.7)
        self.face_detection_threshold = max(0.0, min(1.0, threshold))  # Ensure 0.0-1.0 range

        # Configure snapshot directory
        snapshot_dir = self.args.get("snapshot_dir")
        if snapshot_dir:
            self.snapshot_dir = Path(snapshot_dir)
            self.snapshot_dir.mkdir(parents=True, exist_ok=True)
        else:
            self.snapshot_dir = None

        self._load_person_configs()

    def _log_error(self, message: str, exception: Exception) -> None:
        """Log error with line number information."""
        line_num = "unknown"
        try:
            exc_info = sys.exc_info()
            if exc_info[2]:
                line_num = exc_info[2].tb_lineno
        except (AttributeError, TypeError):
            pass
        finally:
            # CRITICAL: Clear exc_info to prevent memory leak
            exc_info = None
        self.log(f"ERROR: {message}: {exception} (line {line_num})", level="ERROR")

    def _cache_file(self, cache_key: str, file_path: Path, timestamp: float, file_size: int) -> None:
        """Add file to cache with metadata."""
        with self.cache_lock:
            self.file_cache[cache_key] = {
                "file_path": str(file_path),
                "timestamp": timestamp,
                "size": file_size,
                "checksum": hashlib.md5(f"{cache_key}_{file_size}".encode()).hexdigest()
            }

    def _load_person_configs(self) -> None:
        """Load and validate person notification configurations."""
        for person_data in self.args.get("persons", []):
            try:
                name, notify, labels = person_data.get("name"), person_data.get("notify"), person_data.get("labels", [])
                if not all([name, notify, labels]):
                    self.log(f"ERROR: Missing required fields for person config: name={name}, notify={notify}, labels={labels}", level="ERROR")
                    continue

                self.person_configs.append({
                    "name": name,
                    "notify": notify,
                    "labels": set(labels),
                    "cooldown": max(0, person_data.get("cooldown", 0)),
                    "enabled": person_data.get("enabled", True),
                    "zones": set(zones) if (zones := person_data.get("zones")) else None,
                    "cameras": set(cameras) if (cameras := person_data.get("cameras")) else None
                })

            except Exception as e:
                self._log_error("Failed to load person config", e)

    def _setup_mqtt(self) -> None:
        """Set up MQTT connection and subscribe to Frigate events."""
        try:
            self.mqtt = self.get_plugin_api("MQTT")
            if self.mqtt.is_client_connected():
                self.mqtt.mqtt_subscribe(f"{self.mqtt_topic}/#")
                self.mqtt.listen_event(self._handle_mqtt_message, "MQTT_MESSAGE")
                self.log(f"MQTT setup successful, subscribed to {self.mqtt_topic}/#")
            else:
                self.log("ERROR: MQTT client not connected", level="ERROR")
                raise RuntimeError("MQTT client not connected")
        except Exception as e:
            self._log_error("Failed to set up MQTT", e)
            raise

    def _event_processing_worker(self) -> None:
        """Looks for alerts to try again, until the app is stopped."""
        while not self.shutdown_event.is_set():
            try:
                for entry in self._due():
                    self._start(entry)
            except Exception as e:
                self._log_error("Event processing worker error", e)
            time.sleep(0.1)

    def _handle_mqtt_message(self, event_name: str, data: Dict[str, Any], kwargs: Dict[str, Any]) -> None:
        """Handle incoming MQTT messages from Frigate."""
        try:
            if (not data or 'topic' not in data or 'payload' not in data or
                not data['topic'].startswith(self.mqtt_topic)):
                return

            topic = data['topic']
            if not topic.endswith('/events'):
                return

            payload = data['payload']
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except json.JSONDecodeError:
                    self.log("ERROR: Invalid JSON payload", level="ERROR")
                    return

            # Handle frigate/events messages
            event_data = self._extract_event_data(payload)
            if event_data and event_data.get("false_positive", False):
                # T-61: a late false-positive verdict about an event we have
                # already notified withdraws the alert; either way the event
                # goes no further.
                self._maybe_retract(event_data)
                return
            if (not event_data
                    or not self._event_type_wanted(event_data)
                    or not self._zones_satisfied(event_data)
                    or not self._has_potential_recipients(event_data)):
                return
            entry = self._offer(event_data)
            if entry is not None:
                self._start(entry)

        except Exception as e:
            self._log_error("Failed to process MQTT message", e)

    def _notify_mode(self, camera: str) -> str:
        """`end` or `new` for this camera. Unknown values fall back to `end`."""
        mode = self.notify_on.get(camera, self.default_notify_on)
        if mode not in ("end", "new"):
            self.log(
                f"Unknown notify_on value {mode!r} for {camera}; using 'end'",
                level="WARNING",
            )
            return "end"
        return mode

    def _event_type_wanted(self, event_data: Dict[str, Any]) -> bool:
        """Should this MQTT message be acted on at all?

        In `end` mode, only the end message -- unchanged.

        In `new` mode, every message for the event is admitted, and the existing
        `notified_events` set makes sure only the first one actually notifies.
        Filtering to `type == "new"` here instead would be worse: if the very
        first message is dropped for any other reason (no zone yet, no recipient
        at home) the event would then be unreachable for the rest of its life.
        Admitting all of them means the first message that *passes every filter*
        is the one that fires.
        """
        if self._notify_mode(event_data["camera"]) == "new":
            return True
        return event_data["event_type"] == "end"

    def _zones_satisfied(self, event_data: Dict[str, Any]) -> bool:
        """The `only_zones` gate, which is a trap on an early event.

        `entered_zones` is populated as an object *crosses* into a zone, and on
        a `new` message it is usually still empty -- so the obvious change from
        `end` to `new` produces FEWER notifications, not faster ones, and looks
        like the feature simply not working.

        `current_zones` says where the object is right now, which is the
        question actually being asked. Either counts.
        """
        if not self.only_zones:
            return True
        return bool(event_data.get("entered_zones")
                    or event_data.get("current_zones"))

    def _extract_event_data(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Extract and validate event data from payload."""
        try:
            event_data = payload.get("after", {})
            event_id = event_data.get("id")
            if not event_id:
                return None

            # SEC-1: reject, do not sanitise. Both fields reach a filesystem
            # path and an outbound URL, and the broker is typically
            # unauthenticated on the LAN, so anyone who can publish to
            # frigate/events controls them. Rejecting at the boundary means no
            # later code path has to remember to be careful.
            if not is_safe_path_component(event_id):
                self.log(
                    f"Rejecting Frigate event: unsafe event id {event_id!r}",
                    level="WARNING",
                )
                return None

            camera = event_data.get("camera", "Unknown")
            if not is_safe_path_component(camera):
                self.log(
                    f"Rejecting Frigate event {event_id}: unsafe camera name {camera!r}",
                    level="WARNING",
                )
                return None

            label = event_data.get("label", "Unknown")
            entered_zones = event_data.get("entered_zones", [])

            # Extract face detection data - sub_label is an array: [name, confidence]
            face_detected = face_confidence = None
            if self.face_detection_enabled and (sub_label := event_data.get("sub_label")):
                if (isinstance(sub_label, list) and len(sub_label) >= 2 and
                    isinstance(sub_label[0], str) and isinstance(sub_label[1], (int, float)) and
                    sub_label[1] >= self.face_detection_threshold):
                    face_detected = sub_label[0].strip()
                    face_confidence = sub_label[1]

            return {
                "event_id": event_id,
                "camera": camera,
                "label": label,
                "entered_zones": entered_zones,
                "event_type": payload.get("type", ""),
                # AppDaemon answers None when it is stopping the app.
                "timestamp": self.get_now() or datetime.now(timezone.utc).astimezone(),
                "face_detected": face_detected,
                "face_confidence": face_confidence,
                "top_score": event_data.get("top_score", 0.0),
                "current_zones": event_data.get("current_zones", []),
                "stationary": event_data.get("stationary", False),
                "false_positive": event_data.get("false_positive", False),
                # Already in every payload and previously discarded. It is the
                # authoritative "is there an image for this event yet" flag, and
                # asking for a snapshot before it is true is how the ladder
                # below ends up one rung lower than it needs to be.
                "has_snapshot": bool(event_data.get("has_snapshot", False)),
            }

        except Exception as e:
            self._log_error("Failed to extract event data", e)
            return None

    def _entry(self, event_id: str) -> Dict[str, Any]:
        """What is known of an event. The caller holds the lock.

        phones   phone -> what it has had: `face`, `score`, `updates`, and `has`, False when it stands
                 in the daily message. A phone that is not there has had nothing.
        latest   the newest message from Frigate, which a new try uses.
        next     the same, until the job has looked at it. An older one is not needed.
        busy     one job at a time works with the event, so two messages can't pass each other.
        """
        return self.notified_events.setdefault(event_id, _new_entry())

    def _offer(self, event_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """A message from Frigate. Returns the entry when a job has to be started for it.

        Frigate sends updates several times a second. Those with nothing new for anyone end here,
        before a picture is fetched, and while a job runs only the newest is kept.
        """
        with self.notification_lock:
            entry = self._entry(event_data["event_id"])
            entry["face"] = event_data.get("face_detected") or entry["face"]
            # A later message without the name must not turn "Anna" back into "person".
            event_data = {**event_data, "face_detected": entry["face"]}
            entry["latest"] = event_data
            if not any(self._news(config, event_data, entry) for config in self.person_configs):
                return None
            entry["next"] = event_data
            if entry["busy"]:
                return None
            entry["busy"] = True
            return entry

    def _news(self, config, event_data, entry) -> Optional[str]:
        """`"new"`, `"name"`, `"picture"` or None: what the message is to this phone. The caller holds the lock."""
        phone = config["notify"]
        if (entry.get("retracted") or (event_data["event_id"], phone) in self.waiting
                or not self._should_notify_user(config, event_data, math.inf)):
            return None  # one that waits is tried at its time, with the newest message
        had = entry["phones"].get(phone)
        verdict = self._notification_verdict(had, event_data)
        if verdict != "update":
            return verdict
        if event_data.get("face_detected") != had["face"]:
            return "name"
        # Only the phone that shows the event can get a better one, and not in the pause after an alert.
        return "picture" if had["has"] and self._should_notify_user(config, event_data, time.time()) else None

    def _start(self, entry) -> None:
        try:
            self.executor.submit(self._work, entry)
        except Exception as e:  # no thread to be had: free, so that the next message starts it
            with self.notification_lock:
                entry["busy"] = False
            self._log_error("Failed to start the job for an event", e)

    def _work(self, entry) -> None:
        """Everything there is to do for one event, until there is nothing more. `busy` is ours."""
        while True:
            with self.notification_lock:
                event_data, entry["next"] = entry.get("next"), None
                false_alarm = entry.pop("false_alarm", None)
                rows = [] if event_data or false_alarm else self._rows_due(entry)
                if not (event_data or false_alarm or rows):
                    entry["busy"] = False
                    return
            try:
                if false_alarm:
                    self._retract(entry, false_alarm)
                if event_data and not entry.get("retracted"):
                    media_path, _rung = self._fetch_event_image(event_data)
                    self._send_notifications(event_data, media_path, "image" if media_path else None)
                for (_, phone), row in rows:
                    self._try_again(phone, row, entry)
            except Exception as e:
                self._log_error("Failed to tell about an event", e)

    def _should_notify_user(self, config: Dict[str, Any], event_data: Dict[str, Any], current_time: float) -> bool:
        """Check if a user should receive a notification for this event."""
        if not config["enabled"] or event_data["label"] not in config["labels"]:
            return False

        camera = event_data["camera"]
        if config["cameras"] and camera not in config["cameras"]:
            return False

        # Zone matching using both entered and current zones
        if user_zones := config.get("zones"):
            all_zones = set(event_data["entered_zones"]) | set(event_data.get("current_zones", []))
            if not (user_zones & all_zones):
                return False

        # Check cooldown period
        since_last = current_time - self.msg_cooldown.get(f"{config['notify']}/{camera}", 0)
        return since_last < 0 or since_last >= config["cooldown"]  # below 0: the clock was set back

    def _has_potential_recipients(self, event_data: Dict[str, Any]) -> bool:
        """Check if any user would receive notifications for this event."""
        if not self.person_configs:
            return False
        # The pause after an alert is not looked at here: it drops nobody, see _send_notifications.
        return any(self._should_notify_user(config, event_data, math.inf) for config in self.person_configs)

    def _api_root(self) -> str:
        """Frigate's API root, derived from the configured events URL.

        `frigate_url` points at `.../api/events`, which is right for per-event
        endpoints and wrong for `/api/<camera>/latest.jpg`. Derived rather than
        added as a second config key so the two cannot drift apart.
        """
        root = self.frigate_url.rstrip("/")
        return root.removesuffix("/events")

    def _image_ladder(self, event_data: Dict[str, Any]):
        """The rungs to try, best first, as (label, endpoint, url).

        Measured against this Frigate 2026-09-05, all three answer in 11-17 ms,
        so trying three costs nothing a person could perceive:

        1. the event snapshot -- object-framed and the one worth having, but it
           only exists once `has_snapshot` is true;
        2. the event thumbnail -- about 6 KB and available earlier, which is
           what makes notifying on `new` viable at all;
        3. the camera's latest frame -- always there, not object-framed, and far
           better than an alert with no picture.

        Rung 1 is skipped when `has_snapshot` is false rather than fetched and
        discarded. That flag was sitting unread in every MQTT payload.
        """
        event_id = event_data["event_id"]
        camera = event_data["camera"]
        rungs = []
        if event_data.get("has_snapshot"):
            rungs.append(("event snapshot", "snapshot.jpg", None))
        rungs.append(("event thumbnail", "thumbnail.jpg", None))
        rungs.append((
            "camera latest", "latest.jpg",
            f"{self._api_root()}/{camera}/latest.jpg",
        ))
        return rungs

    def _fetch_event_image(self, event_data: Dict[str, Any]):
        """Walk the ladder. Returns (relative_path, label) or (None, None).

        A rung that returns an unusable body drops to the next one rather than
        being retried in place: if Frigate says "not a JPEG" it will say so
        again, and the next rung is a different question.
        """
        event_id = event_data["event_id"]
        camera = event_data["camera"]
        for label, endpoint, url in self._image_ladder(event_data):
            try:
                path = self._download_media_with_retry(
                    event_id, camera, endpoint, ".jpg", self.media_timeout, url=url
                )
            except Exception as e:
                self._log_error(f"Image rung '{label}' failed for {event_id}", e)
                continue
            if path:
                if label != "event snapshot":
                    # Worth a line: a camera that always falls back is telling
                    # you something about itself, and the old code could not
                    # have said which picture it sent.
                    self.log(
                        f"Image for {event_id} came from the '{label}' rung",
                        level="INFO",
                    )
                return path, label
        self.log(
            f"No usable image for {event_id} on {camera} after "
            f"{len(self._image_ladder(event_data))} rung(s) -- notifying without one",
            level="WARNING",
        )
        return None, None

    def _download_media_with_retry(
        self, event_id: str, camera: str, endpoint: str, extension: str,
        max_timeout: int, url: Optional[str] = None
    ) -> Optional[str]:
        """Download one URL, retrying only what a retry can fix.

        The old ladder treated every failure identically, so a *deterministic*
        verdict -- a body that is not a JPEG, an empty response -- got three
        fetches of identical bytes plus ~6 s of backoff to reach the identical
        answer. That is where one bad snapshot became three ERROR lines, and on
        the doorbell it also delayed the very notification Sprint 06 exists to
        speed up: the ladder's next rung was the productive move all along.

        Transient failures are still retried: a truncated body or a short read
        means the writer may not have finished (the exact race the old 50 KB
        floor was patching), and network errors are transient by nature.

        Premise correction, recorded because the ticket claimed otherwise: the
        `time.sleep` here runs on this app's own ThreadPoolExecutor
        (`_event_processing_worker` submits to it), NOT on an AppDaemon worker
        thread. It delays this app's queue and nothing else, so converting the
        flow to `run_in` callbacks would buy complexity, not safety.
        """
        start_time = time.time()
        max_attempts = 3

        for attempt in range(1, max_attempts + 1):
            current_time = time.time()
            if current_time - start_time >= max_timeout:
                break

            try:
                media_path = self._download_media(event_id, camera, endpoint, extension, url=url)
                if media_path:
                    return media_path
            except MediaInvalid as e:
                if not jpeg_check.is_transient(e.reason):
                    # Refetching identical bytes yields the identical verdict.
                    # One line, no sleep, and the image ladder falls to its
                    # next rung -- which is a different question, not a retry.
                    self.log(
                        f"{endpoint} for {event_id} is unusable ({e.reason}) "
                        f"-- not retrying, a refetch cannot change the answer",
                        level="WARNING",
                    )
                    return None
                self._log_error(
                    f"Media download attempt {attempt} failed for {event_id}", e)
            except Exception as e:
                self._log_error(
                    f"Media download attempt {attempt} failed for {event_id}", e)

            # Backoff only between attempts that can turn out differently.
            if attempt < max_attempts:
                delay = min(2 ** attempt, 4)  # 2s, 4s max
                time.sleep(delay)

        return None

    def _is_within_snapshot_dir(self, path: Path) -> bool:
        """True if `path` resolves to somewhere inside snapshot_dir.

        resolve() is what makes this worth having over a string prefix test: it
        collapses '..' and follows symlinks, so a symlinked camera directory
        pointing outside the tree is caught too. Both paths are resolved, since
        snapshot_dir may itself sit behind a symlink.

        Returns False rather than raising on a path the OS cannot resolve --
        refusing to write is always the safe answer here.
        """
        if not self.snapshot_dir:
            return False
        try:
            return path.resolve().is_relative_to(self.snapshot_dir.resolve())
        except (OSError, ValueError, RuntimeError):
            return False

    def _download_media(self, event_id: str, camera: str, endpoint: str, extension: str, url: Optional[str] = None) -> Optional[str]:
        """Download media file from Frigate."""
        if not self.snapshot_dir:
            self.log(f"ERROR: No snapshot directory configured, cannot download {endpoint}", level="ERROR")
            return None

        cache_key = f"{event_id}_{camera}_{endpoint}"

        # Check cache first
        with self.cache_lock:
            cache_entry = self.file_cache.get(cache_key)
            if cache_entry:
                cache_age = time.time() - cache_entry["timestamp"]
                if cache_age < self.cache_ttl_hours * 3600:
                    # Always return relative path for consistency
                    cached_path = cache_entry["file_path"]
                    if cached_path.startswith(str(self.snapshot_dir)):
                        return str(Path(cached_path).relative_to(self.snapshot_dir))
                    # If cached path is already relative, return as-is
                    return cached_path

        # Download new media
        now = self.get_now()
        date_dir = now.strftime("%Y-%m-%d")
        target_dir = self.snapshot_dir / camera / date_dir

        # SEC-1 defence in depth. _extract_event_data already rejects unsafe
        # values, so reaching this branch means a caller bypassed that gate --
        # a new code path, a cached entry, or a future refactor. Check anyway:
        # the cost is one resolve() per download and the failure it prevents is
        # an arbitrary file write as the AppDaemon user.
        if not self._is_within_snapshot_dir(target_dir):
            self.log(
                f"REFUSING download: target directory {target_dir} escapes "
                f"{self.snapshot_dir} (camera={camera!r})",
                level="ERROR",
            )
            return None

        target_dir.mkdir(parents=True, exist_ok=True)

        filename = f"{now.strftime('%Y%m%d_%H%M%S')}--{event_id}{extension}"
        target_path = target_dir / filename
        relative_path = f"{camera}/{date_dir}/{filename}"

        if not self._is_within_snapshot_dir(target_path):
            self.log(
                f"REFUSING download: target path {target_path} escapes "
                f"{self.snapshot_dir} (event_id={event_id!r})",
                level="ERROR",
            )
            return None

        if target_path.exists():
            self._cache_file(cache_key, target_path, time.time(), target_path.stat().st_size)
            return relative_path

        media_url = url or f"{self.frigate_url}/{event_id}/{endpoint}"
        req = urllib.request.Request(media_url)
        req.add_header('User-Agent', 'FrigateNotifier/1.0')

        try:
            with urllib.request.urlopen(req, timeout=self.connection_timeout) as response:
                if response.status >= 400:
                    raise Exception(f"HTTP Error {response.status}")

                content = response.read()
                file_size = len(content)

                # Structural validation, not a size guess. See jpeg_check: the
                # end-of-image marker is the precise version of the check the
                # old 50 KB floor approximated, and Content-Length catches a
                # body that arrived short.
                ok, reason = jpeg_check.check(
                    content, content_length=response.headers.get("Content-Length")
                )
                if not ok:
                    raise MediaInvalid(reason)

                # Write file to disk
                with open(target_path, 'wb') as f:
                    f.write(content)

            # Cache the downloaded file
            self._cache_file(cache_key, target_path, time.time(), file_size)
            return relative_path

        except Exception:
            # Clean up partial file on error
            if target_path.exists():
                target_path.unlink()
            raise

    def _notification_verdict(self, prior, event_data):
        """`"new"`, `"update"` or None for a message about this event.

        The companion app replaces any notification carrying a `tag` it has
        already shown, so an improved alert takes the place of the first rather
        than arriving beside it. That is what makes notifying on `new` bearable:
        the household gets *"person at the front door"* immediately and it
        becomes *"Anna at the front door"* with a better picture, as one
        notification that changes.

        Only two things count as better, and both are things a person would
        notice:

        * **a face was recognised** -- the whole point of the early alert is
          "who is it", and that answer arrives late by nature;
        * **the detection score improved materially** -- Frigate's first frame
          of a person is often its worst, and the snapshot follows the score.

        Everything else is held. Frigate emits `update` continuously while an
        object is in frame, so without this one visitor becomes a stream, and
        the cap bounds even the cases that do qualify.
        """
        if prior is None:
            return "new"

        if prior.get("retracted"):
            # T-61: once withdrawn, an event stays withdrawn -- a later
            # update must not resurrect a cleared alert.
            return None

        if prior.get("updates", 0) >= self.max_notification_updates:
            return None

        face_now = event_data.get("face_detected")
        if face_now and face_now != prior.get("face"):
            return "update"

        try:
            gain = float(event_data.get("top_score") or 0) - float(prior.get("score") or 0)
        except (TypeError, ValueError):
            gain = 0
        if gain >= self.score_improvement:
            return "update"

        return None

    def _report_gate(self, key: str, target: str, reason: str) -> None:
        """Count the decision in irisone.notify_gate_stats (IQ-28). Never blocks a send."""
        try:
            self.fire_event(irisone_bus.GATE_EVENT, **irisone_bus.gate_event(
                self.name, key, target, policy.URGENT, True, reason))
        except Exception as e:  # the counter is evidence, not a dependency
            self.log(f"[presence] could not report gate decision: {e}", level="WARNING")

    def _maybe_retract(self, event_data):
        """T-61: clear a delivered alert Frigate has recanted.

        Rules, per the ticket: never after a face was named (the alert has
        become "who", not "something"); never past retract_within seconds
        (someone may have acted on it); once retracted, stays retracted.
        The clear goes only to the recipients who actually got the alert.
        """
        if not self.retract_false_positives:
            return
        with self.notification_lock:
            entry = self.notified_events.get(event_data["event_id"])
            if entry is None:
                return
            # Only a job may do it: an alert can be on its way, and would come after the clearing.
            entry["false_alarm"] = event_data["event_id"]
            if entry.get("busy"):
                return
            entry["busy"] = True
        self._work(entry)

    def _retract(self, prior, event_id: str) -> None:
        with self.notification_lock:
            if prior.get("retracted"):
                return
            if prior.get("face"):
                self.log(f"Not retracting {event_id}: face was named "
                         f"({prior['face']})")
                return
            for key in [k for k in self.waiting if k[0] == event_id]:
                del self.waiting[key]
                self.log(f"The alert about {event_id} that waited for {key[1]} is dropped: Frigate says it was nothing")
            age = time.time() - prior.get("first_ts", 0)
            if age > self.retract_within:
                self.log(f"Not retracting {event_id}: alert is {age:.0f}s "
                         f"old (> retract_within {self.retract_within:.0f}s)")
                return
            prior["retracted"] = True
            recipients = list(prior.get("recipients", []))
        for notify in recipients:
            try:
                self.call_service(
                    f"notify/{notify}",
                    message="clear_notification",
                    data={"tag": f"frigate-{event_id}"},
                )
            except Exception as e:
                self.log(f"Failed to clear notification for {notify}: {e}",
                         level="WARNING")
        self.log(f"Retracted false positive {event_id} for "
                 f"{len(recipients)} recipient(s)")

    def _send_notifications(
        self, event_data: Dict[str, Any], media_path: Optional[str], media_type: Optional[str]
    ) -> None:
        """One message from Frigate to every phone it is news to."""
        started, sent = time.time(), 0
        for config in self.person_configs:
            with self.notification_lock:
                entry = self._entry(event_data["event_id"])
                news = self._news(config, event_data, entry)
            if news is None:
                continue
            # Minutes come in one go after a stop, so then only the gate paces.
            if not event_data.get("missed") and not self._should_notify_user(config, event_data, time.time()):
                self._hold(config, event_data, "too soon after the last alert from this camera")
                self._had(config, event_data, entry, has=False)
                continue
            sent += self._tell(config, event_data, media_path, media_type, entry, better_picture=news == "picture")
        if sent:
            self.log(f"Sent {sent} notifications for {event_data['event_id']} in {time.time() - started:.3f}s")

    def _had(self, config, event_data, entry, has: bool) -> None:
        """Note what this phone has had of the event. Nothing waits for it any more."""
        phone = config["notify"]
        with self.notification_lock:
            self.waiting.pop((event_data["event_id"], phone), None)
            before = entry["phones"].get(phone)
            entry["phones"][phone] = {
                "face": event_data.get("face_detected"),
                "score": max(float(event_data.get("top_score") or 0), before["score"] if before else 0),
                "updates": before["updates"] + 1 if before else 0,
                "has": has or bool(before and before["has"])}
            if has and phone not in entry["recipients"]:
                entry["recipients"].append(phone)

    def _hold(self, config, event_data, why: str, level: str = "INFO") -> None:
        """Into the daily message."""
        camera, face, label = event_data["camera"], event_data.get("face_detected"), event_data["label"]
        source = f"{camera} ({face})" if face else camera
        text = f"{source}: {label} {event_data['timestamp'].strftime('%H:%M:%S')}"
        try:
            held = message_gate.hold(source, label, config["notify"], text)
            problem = "nobody delivers a daily message to that phone, or it is full"
        except Exception as e:
            held, problem = False, f"the daily message could not be written ({type(e).__name__}: {e})"
        if held:
            self.log(f"{text} to {config['name']} is in the daily message: {why}", level=level)
        else:
            self.log(f"{text} was not told to {config['name']}: {why}, and {problem}", level="WARNING")

    def _message(self, event_data: Dict[str, Any], media_path: Optional[str], media_type: Optional[str]):
        """(title, message, data) of the alert."""
        event_id = event_data["event_id"]
        camera = event_data["camera"]
        label = event_data["label"]
        timestamp = event_data["timestamp"].strftime("%H:%M:%S")
        zone_str = ", ".join(event_data["entered_zones"]) if event_data["entered_zones"] else "No zones"

        clip_url = f"{self.ext_domain}/api/frigate/frigate/notifications/{event_id}/clip.mp4"
        # Build notification data
        notification_data = {
            "actions": [
                {"action": "URI", "title": "Open Camera", "uri": f"homeassistant://navigate/dashboard-kameror/{camera}"},
                {"action": "URI", "title": "Video", "uri": clip_url}
            ],
            # Tapping the notification body/image opens the clip, not the
            # default dashboard (owner 2026-11-19).
            "clickAction": clip_url,
            "channel": f"frigate-{camera}",
            # Same tag => the companion app REPLACES the earlier notification
            # instead of stacking a second one. Keyed per event, so two people
            # at two doors are two alerts, and one person is always one.
            "tag": f"frigate-{event_id}",
            "importance": "high",
            "visibility": "public",
            "priority": "high",
            "ttl": 0,
            "event_id": event_id,
            "timestamp": timestamp,
            "notification_icon": self.cam_icons.get(camera, "mdi:cctv"),
            "confirmation": True
        }

        if media_path and media_type == "image":
            # Serve the image from Frigate's notification endpoint, not from our
            # own copy. See H-09: the snapshots moved out of <config>/www to
            # keep them out of every backup, and /media requires authentication
            # -- verified, it returns 401 anonymously. The companion app does
            # NOT authenticate that path, so the notification arrived with a
            # blank image and nothing errored anywhere.
            #
            # This endpoint returns the identical bytes without a token
            # (measured 2026-09-01: both 92326 b for the same event), and it is
            # the same path the Video action below has always used.
            notification_data["image"] = (
                f"{self.ext_domain}/api/frigate/{self.frigate_client_id}"
                f"/notifications/{event_id}/snapshot.jpg"
            )

        # Build notification content
        face_detected = event_data.get("face_detected")
        title = f"{face_detected} ({label}) @ {camera}" if face_detected else f"{label} @ {camera}"
        message = f"{timestamp} - {zone_str} (ID: {event_id})"

        return title, message, notification_data

    def _tell(self, config, event_data, media_path, media_type, entry, better_picture=False, last=False) -> bool:
        """One alert to one phone. True when Home Assistant took it.

        Not taken: it waits in `self.waiting` and is tried again. Never raises, so that one phone's
        trouble can't stop the next one's alert.

        `better_picture`: the phone has this event, and the new message only replaces the picture.
        It is no news, so it passes the gate, makes no sound, and is not tried again.
        `last`: too old for an alert now. It goes in the daily message, which needs no Home Assistant.
        """
        event_id, camera, label = event_data["event_id"], event_data["camera"], event_data["label"]
        phone, face = config["notify"], event_data.get("face_detected")
        answer = None
        try:
            title, message, data = self._message(event_data, media_path, media_type)
            with self.notification_lock:
                again = (event_id, phone) in self.waiting
            # A failed call can have reached the phone all the same. Then this one replaces it in silence.
            if better_picture or again:
                data["alert_once"] = True

            in_home = self._in_home(phone)
            # URGENT (owner, IQ-25 2026-10-29): every camera alert, including a recognised face, "only
            # due to the fact that facial recognision doesn't work well yet" (T-76 revisits). The policy
            # never drops it; it is called so the class is stated (IQ-12) and counted (IQ-28).
            _, reason = policy.should_notify(policy.URGENT, in_home)
            self._report_gate(camera, phone, reason)
            if better_picture:
                answer = self.call_service(f"notify/{phone}", title=title, message=message, data=data)
                outcome = message_gate.OUT_SENT if message_gate.was_told(answer) else message_gate.OUT_FAILED
            else:
                # A recognised person is news of its own beside "somebody is there".
                outcome, answer = message_gate.deliver(
                    self, message_gate.DAILY if last else message_gate.CAMERA,
                    f"{camera} ({face})" if face else camera, label,
                    phone, f"{title} {event_data['timestamp'].strftime('%H:%M:%S')}",
                    lambda: self.call_service(f"notify/{phone}", title=title, message=message, data=data),
                    watch=self._watch(in_home))
            why = "Home Assistant did not take it"
        except Exception as e:
            outcome, why = message_gate.OUT_FAILED, f"{type(e).__name__}: {e}"

        if last and outcome in (message_gate.OUT_KEPT, message_gate.OUT_FAILED):
            kept = outcome == message_gate.OUT_KEPT
            self.log(f"Alert about {event_id} never reached {config['name']}: "
                     + ("it is in the daily message" if kept else f"nobody was told ({why})"),
                     level="WARNING" if kept else "ERROR")
            self._had(config, event_data, entry, has=False)
            return False
        if outcome == message_gate.OUT_FAILED:
            if better_picture:
                self.log(f"A better picture of {event_id} did not reach {config['name']}: {why}", level="WARNING")
                self._had(config, event_data, entry, has=True)
            else:
                self._wait(config, event_data, media_path, media_type, entry, why)
            return False

        self._had(config, event_data, entry, has=outcome != message_gate.OUT_KEPT)
        if outcome == message_gate.OUT_KEPT:
            return False
        if not better_picture:
            with self.notification_lock:
                self.msg_cooldown[f"{phone}/{camera}"] = time.time()

        log_parts = [f"Notification sent to {config['name']} - {title} - Event ID: {event_id}"]
        if isinstance(answer, dict) and answer.get("ad_status") == "TIMEOUT":
            log_parts.append("Home Assistant did not answer in time")
            if not better_picture:
                self._hold(config, event_data, "sent, but Home Assistant did not answer", "WARNING")
        if media_path:
            log_parts.append(f"{media_type}: {media_path}")
        if face:
            face_part = f"Face: {face}"
            if face_confidence := event_data.get('face_confidence'):
                face_part += f" (confidence: {face_confidence:.2f})"
            log_parts.append(face_part)
        self.log(" - ".join(log_parts))
        return True

    def _in_home(self, phone: str):
        """Is the phone's owner at home? A read that fails must not delay or stop an alert: None."""
        try:
            domain = self.get_state(irisone_bus.DOMAIN)
        except Exception as e:
            self.log(f"[presence] read failed, sending anyway: {e}", level="WARNING")
            domain = None
        return irisone_bus.presence_for_target(domain, phone, time.time())[0]

    def _watch(self, in_home) -> bool:
        """At night, or when this person is out, somebody by the house matters more than a quiet
        phone: then only the time between two messages from one camera holds."""
        try:
            return in_home is False or policy.in_quiet_hours(self.get_now().hour)
        except Exception:
            return True  # the hour can't be read: let it through

    def _wait(self, config, event_data, media_path, media_type, entry, why) -> None:
        """Home Assistant did not take the alert: try again later, or give up."""
        key = (event_data["event_id"], config["notify"])
        now = time.monotonic()
        with self.notification_lock:
            first = self.waiting.get(key, {}).get("first", now)
            due = next((first + s for s in RETRY_AFTER if first + s > now), None)
            if due is not None:
                self.waiting[key] = {"first": first, "due": due, "event": event_data, "media": (media_path, media_type)}
        if due is None:
            self._tell(config, event_data, media_path, media_type, entry, last=True)
            return
        self.log(f"Alert about {key[0]} did not reach {config['name']} ({why}), "
                 f"trying again in {due - now:.0f} s", level="WARNING")

    def _due(self) -> list:
        """The events with an alert whose time has come, and that nobody works with. They are busy now."""
        found = []
        with self.notification_lock:
            for (event_id, _), row in self.waiting.items():
                entry = self._entry(event_id)
                if row["due"] <= time.monotonic() and not entry["busy"]:
                    entry["busy"] = True
                    found.append(entry)
        return found

    def _rows_due(self, entry) -> list:
        """This event's alerts whose time has come. The caller holds the lock."""
        now = time.monotonic()
        return [(key, dict(row)) for key, row in self.waiting.items()
                if row["due"] <= now and self.notified_events.get(key[0]) is entry]

    def _try_again(self, phone: str, row: Dict[str, Any], entry) -> None:
        config = next((c for c in self.person_configs if c["notify"] == phone), None)
        if config is None:
            with self.notification_lock:
                self.waiting.pop((row["event"]["event_id"], phone), None)
            self.log(f"Alert about {row['event']['event_id']} dropped: {phone} is no longer in the settings", level="WARNING")
            return
        with self.notification_lock:
            event_data = entry["latest"] or row["event"]
        self._tell(config, event_data, *row["media"], entry)
        with self.notification_lock:
            if entry["latest"] is not event_data:  # a name can have come during the call
                entry["next"] = entry["latest"]

    def _cleanup_old_files(self, **kwargs) -> None:
        """Clean up old image files to prevent disk space issues."""
        if not self.snapshot_dir or not self.snapshot_dir.exists():
            return

        try:
            cutoff = time.time() - self.max_file_age_days * 86400
            removed = {}
            bytes_freed = 0

            for file_path in self.snapshot_dir.rglob("*"):
                if not file_path.is_file():
                    continue
                ext = file_path.suffix.lower()
                if ext in self.cleanup_extensions:
                    limit = cutoff
                elif ext in self.video_extensions and self.max_video_age_days is not None:
                    limit = time.time() - self.max_video_age_days * 86400
                else:
                    # Unknown extension, or video with no retention configured.
                    # Explicit null in the yaml: keep this video forever.
                    continue
                try:
                    st = file_path.stat()
                    if st.st_mtime >= limit:
                        continue
                    file_path.unlink()
                except OSError:
                    # A file vanishing mid-sweep, or a permission problem on one
                    # entry, must not abandon the rest of the cleanup.
                    continue
                removed[ext] = removed.get(ext, 0) + 1
                bytes_freed += st.st_size

            # Date directories accumulate forever otherwise: one per camera per
            # day, left behind empty once their contents age out.
            dirs_removed = 0
            for d in sorted(self.snapshot_dir.rglob("*"), key=lambda p: len(p.parts), reverse=True):
                if not d.is_dir():
                    continue
                try:
                    d.rmdir()          # only succeeds when empty
                    dirs_removed += 1
                except OSError:
                    pass

            if removed or dirs_removed:
                by_ext = ", ".join(f"{n} {e}" for e, n in sorted(removed.items()))
                self.log(
                    f"Cleaned up {sum(removed.values())} files "
                    f"({by_ext or 'none'}), {bytes_freed / 1048576:.0f} MB, "
                    f"{dirs_removed} empty directories"
                )

        except Exception as e:
            self._log_error("Failed to cleanup old files", e)

    def _cleanup_cache(self, **kwargs) -> None:
        """Clean up expired cache entries and limit cache size."""
        try:
            cutoff_time = time.time() - self.cache_ttl_hours * 3600
            with self.cache_lock:
                expired_keys = [key for key, entry in self.file_cache.items() if entry["timestamp"] < cutoff_time]
                for key in expired_keys:
                    del self.file_cache[key]

                if len(self.file_cache) > self.MAX_CACHE_SIZE:
                    entries_to_remove = len(self.file_cache) - self.MAX_CACHE_SIZE
                    oldest_entries = sorted(self.file_cache.items(), key=lambda x: x[1]["timestamp"])
                    for key, _ in oldest_entries[:entries_to_remove]:
                        del self.file_cache[key]

            if expired_keys:
                self.log(f"Cleaned up {len(expired_keys)} expired cache entries")
        except Exception as e:
            self._log_error("Failed to cleanup cache", e)

    def _cleanup_notified_events(self, **kwargs) -> None:
        """Clean up notified events set to prevent memory leaks."""
        try:
            # CRITICAL: Clean up cooldown dictionary to prevent memory leak
            current_time = time.time()
            if self.person_configs:
                max_cooldown = max(config.get("cooldown", 0) for config in self.person_configs)
            else:
                max_cooldown = 3600  # Default 1 hour when no person configs
            cutoff_time = current_time - (max_cooldown * 2)  # Keep 2x max cooldown for safety

            with self.notification_lock:
                # The oldest only: an event that goes on would be told again if it were forgotten.
                extra = len(self.notified_events) - self.MAX_NOTIFIED_EVENTS
                if extra > 0:
                    by_age = sorted(self.notified_events, key=lambda k: self.notified_events[k].get("first_ts", 0))
                    in_use = {key[0] for key in self.waiting}
                    for event_id in by_age[:extra]:
                        if event_id in in_use or self.notified_events[event_id].get("busy"):
                            continue
                        del self.notified_events[event_id]
                    self.log(f"Forgot the {extra} oldest of the events already told")

                # Clean up cooldown dictionary (must be inside same lock as notifications)
                keys_to_remove = [key for key, timestamp in self.msg_cooldown.items() if timestamp < cutoff_time]
                for key in keys_to_remove:
                    del self.msg_cooldown[key]

                if keys_to_remove:
                    self.log(f"Cleaned up {len(keys_to_remove)} expired cooldown entries to prevent memory leak")

        except Exception as e:
            self._log_error("Failed to cleanup notified events", e)
