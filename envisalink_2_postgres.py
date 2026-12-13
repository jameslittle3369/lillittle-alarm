#!/usr/bin/env python3
"""envisalink_2_postgres.py -- feed everything an EnvisaLink EVL3/4
module reports (raw TPI lines, keypad state, Contact ID events, and the
zone/partition/trouble events derived from them) into
sensors-backend-fastapi. See README.md "What gets logged".

This panel turned out to speak EnvisaLink's **Ademco/Honeywell Vista**
TPI variant, not DSC's numbered-code TPI protocol (confirmed live: the
device sends a plaintext "Login:" prompt and "%CC,DATA$"-style status
lines carrying literal keypad display text, e.g.
"%00,01,5C28,08,00, DISARMED CHIME   Ready to Arm  $" -- nothing like
DSC's "CCCDDDCKS" checksummed numeric-code format). ADT historically
resold rebranded Honeywell/Ademco Vista panels (e.g. "Safewatch Pro"),
which is almost certainly what's actually installed here despite it
being sold/thought-of as "a DSC system."

Protocol details below are verified against the official EnvisaLink TPI
Programmer's Document (Ademco edition, v1.03) -- specifically cross-
checked by decoding this panel's own live "5C28"/"5C08" icon bitfields
against the doc's bit table and confirming they match the keypad text
exactly (LOW BATTERY bit <-> "SYSTEM LO BAT"; CHIME+READY bits <->
"DISARMED CHIME Ready to Arm") -- not guessed.

Unlike the other sensors-apps (one-shot "poll vendor API, push, exit"
scripts run on a systemd timer), this protocol is inherently push-based
over a persistent TCP connection (default port 4025) -- the panel sends
an unsolicited status line the instant something changes. So this
script runs continuously (systemd service, not timer, matching
rtl-postgres's shape), maintaining that one connection and pushing each
event to the API as it arrives.

Only EnvisaLink's own TPI password is needed (the same password used to
log into the EnvisaLink's local web page) -- there is no username field
at all in this protocol, and no DSC-style separate panel access code is
needed since this app only listens for status broadcasts; it never
arms, disarms, or bypasses anything.

This protocol doesn't expose zone labels/types at all, only zone
numbers -- see zone_map.json (and the optional partition_map.json) for
supplying your own numbers -> names/types.

Usage:
    python envisalink_2_postgres.py [--verbose] [--env-file PATH]

Configuration comes from a .env file (see .env.example) or the ambient
environment.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - dependency guard
    sys.exit("Missing dependency 'python-dotenv'.  Run: pip install -r requirements.txt")

try:
    import requests
except ImportError:  # pragma: no cover - dependency guard
    sys.exit("Missing dependency 'requests'.  Run: pip install -r requirements.txt")

# ---- TPI message format (EnvisaLink TPI Programmer's Document, Ademco
# edition v1.03): every status line is "%CC,DATA$" where CC is a 2-hex-
# digit command code. Login is plaintext password + CR -- no username,
# no checksum, no coded login-response message (just "OK"/"FAILED").
MESSAGE_RE = re.compile(r"^%([0-9A-Fa-f]{2}),(.*)\$$")

CMD_KEYPAD_UPDATE = "00"  # partition, 16-bit icon bitfield, zone/user, beep, 32-char display text
CMD_ZONE_STATE = "01"  # 8-byte (16 hex char) little-endian bitfield, one bit per zone 1-64
CMD_PARTITION_STATE = "02"  # 8-byte hex string, one status byte per partition 1-8
CMD_CID_EVENT = "03"  # Realtime Contact ID event: QXXXPPZZZ
# Anything else (e.g. FF Zone Timer Dump) isn't parsed, but every line
# after login is still stored raw via alarm-tpi/messages.

# Icon/LED bitfield bit positions (Virtual Keypad Update, command 00).
ICON_BIT_ARMED_STAY = 15
ICON_BIT_LOW_BATTERY = 14
ICON_BIT_FIRE = 13
ICON_BIT_READY = 12
ICON_BIT_CHECK_TROUBLE = 9
ICON_BIT_ARMED_ZERO_ENTRY = 7
ICON_BIT_CHIME = 5
ICON_BIT_BYPASS = 4
ICON_BIT_AC_PRESENT = 3
ICON_BIT_ARMED_AWAY = 2
ICON_BIT_ALARM_MEMORY = 1
ICON_BIT_ALARM = 0

# Every documented icon bit, by the column name the API stores it under.
ICON_BITS = {
    "armed_stay": ICON_BIT_ARMED_STAY,
    "low_battery": ICON_BIT_LOW_BATTERY,
    "fire": ICON_BIT_FIRE,
    "ready": ICON_BIT_READY,
    "check_trouble": ICON_BIT_CHECK_TROUBLE,
    "armed_zero_entry": ICON_BIT_ARMED_ZERO_ENTRY,
    "chime": ICON_BIT_CHIME,
    "bypass": ICON_BIT_BYPASS,
    "ac_present": ICON_BIT_AC_PRESENT,
    "armed_away": ICON_BIT_ARMED_AWAY,
    "alarm_memory": ICON_BIT_ALARM_MEMORY,
    "alarm": ICON_BIT_ALARM,
}

# Trouble conditions logged to alarm-trouble/log, from the parsed icon
# flags. Each is posted when it appears and as "<name>_restored" when it
# clears.
TROUBLE_CONDITIONS = {
    "low_battery": lambda icons: icons["low_battery"],
    "fire": lambda icons: icons["fire"],
    "ac_trouble": lambda icons: not icons["ac_present"],
    "system_trouble": lambda icons: icons["check_trouble"],
}

# Confirmed partition-status byte values (command 02); the doc mentions
# a fuller 00-10 range but only documents these explicitly -- anything
# else is reported as a raw "status_<hex>" string rather than guessed.
PARTITION_STATUS = {
    "01": "ready",
    "04": "armed_stay",
    "05": "armed_away",
    "08": "alarm",
}

RECONNECT_MIN = 2.0
RECONNECT_MAX = 128.0
LOGIN_TIMEOUT = 10.0
# No client-initiated keepalive in this protocol variant (unlike DSC's
# "000" command) -- the panel broadcasts keypad updates on its own as
# the display refreshes, which keeps the connection naturally active.
# This is just the dead-connection safety net: no traffic at all for
# this long means the connection is actually dead.
READ_TIMEOUT = 300.0


def _describe(exc: BaseException) -> str:
    """Exception name plus message; a bare TimeoutError has no message."""
    message = str(exc)
    return f"{type(exc).__name__}: {message}" if message else type(exc).__name__


def load_json_map(path: str) -> dict[str, Any]:
    p = Path(path)
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text())
    except (json.JSONDecodeError, OSError) as exc:
        print(f"warning: failed to read {path}: {exc}", file=sys.stderr)
        return {}


@dataclass
class Config:
    host: str
    port: int
    password: str
    api_base_url: str
    zone_map: dict[str, dict[str, str]] = field(default_factory=dict)
    partition_map: dict[str, str] = field(default_factory=dict)
    verbose: bool = False

    @classmethod
    def from_env(cls, env_file: str, verbose: bool) -> "Config":
        load_dotenv(env_file)

        host = os.getenv("ENVISALINK_HOST", "").strip()
        password = os.getenv("ENVISALINK_PASSWORD", "")
        api_base_url = os.getenv("API_BASE_URL", "").rstrip("/")
        if not host:
            sys.exit("ENVISALINK_HOST must be set in .env")
        if not password:
            sys.exit("ENVISALINK_PASSWORD must be set in .env")
        if not api_base_url:
            sys.exit("API_BASE_URL must be set in .env")

        zone_map = load_json_map(os.getenv("ZONE_MAP_FILE", "zone_map.json"))
        partition_map_raw = load_json_map(os.getenv("PARTITION_MAP_FILE", "partition_map.json"))
        partition_map = {
            k: (v.get("name", k) if isinstance(v, dict) else str(v))
            for k, v in partition_map_raw.items()
        } or {"1": "Main"}

        return cls(
            host=host,
            port=int(os.getenv("ENVISALINK_PORT", "4025")),
            password=password,
            api_base_url=api_base_url,
            zone_map=zone_map,
            partition_map=partition_map,
            verbose=verbose,
        )


class Pusher:
    """POSTs one event to one endpoint. A plain synchronous `requests`
    call made from inside the async loop -- even with every raw line
    posted, traffic is a line every few seconds (not a per-second stream
    like rtl_433), so blocking the loop for one HTTP request isn't worth
    an async HTTP client dependency. The short timeout keeps a down API
    from stalling the read loop for long."""

    def __init__(self, api_base_url: str, verbose: bool) -> None:
        self.api_base_url = api_base_url
        self.verbose = verbose

    def push(self, path: str, body: dict[str, Any], label: str) -> None:
        url = f"{self.api_base_url}/{path}"
        try:
            response = requests.post(url, json=body, timeout=5)
            response.raise_for_status()
            if self.verbose:
                print(f"{label}: created={response.json().get('created')}")
        except requests.RequestException as exc:
            print(f"error posting to {path}: {exc}", file=sys.stderr)


class EnvisalinkClient:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.pusher = Pusher(config.api_base_url, config.verbose)
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        # None until the first zone-state message arrives, so that first
        # message is treated as a baseline sync (no synthetic "open"
        # events for zones that were already open before this connection
        # started) rather than every currently-open zone looking "new".
        self._last_open_zones: set[int] | None = None
        # Same idea for trouble conditions: None until the first keypad
        # update, which posts every condition's current state (the API
        # dedups) so anything that cleared while disconnected is logged.
        self._last_troubles: set[str] | None = None

    def log(self, msg: str) -> None:
        if self.config.verbose:
            # Scrub the TPI password if it ever ends up in a log line.
            print(msg.replace(self.config.password, "*" * len(self.config.password)))

    async def run(self) -> None:
        """Connect, log in, and listen forever -- reconnecting with
        exponential backoff on any failure. systemd's Restart=always is
        the final safety net, but reconnecting ourselves first avoids a
        full process restart (and the "service flapping" look in
        `systemctl status`) for an ordinary dropped connection."""
        reconnect_delay = RECONNECT_MIN
        while True:
            try:
                await self._connect_and_listen()
                reconnect_delay = RECONNECT_MIN  # clean disconnect, not a failure
            except (OSError, asyncio.IncompleteReadError, TimeoutError) as exc:
                print(f"connection lost: {_describe(exc)}", file=sys.stderr)
            except Exception as exc:  # noqa: BLE001 -- keep the service alive; log and retry
                print(f"unexpected error: {_describe(exc)}", file=sys.stderr)
            self._last_open_zones = None
            self._last_troubles = None
            print(f"reconnecting in {reconnect_delay:.0f}s...", file=sys.stderr)
            await asyncio.sleep(reconnect_delay)
            reconnect_delay = min(reconnect_delay * 2, RECONNECT_MAX)

    async def _connect_and_listen(self) -> None:
        self.log(f"connecting to {self.config.host}:{self.config.port}")
        reader, writer = await asyncio.open_connection(self.config.host, self.config.port)
        self._reader, self._writer = reader, writer
        try:
            await self._login()
            await self._read_loop()
        finally:
            writer.close()

    async def _login(self) -> None:
        # No username field, no coded command, no checksum in this
        # protocol variant -- just the plaintext password + CR. We can
        # send it immediately without waiting to see the "Login:" banner
        # first (TCP is full-duplex; the panel doesn't care what order
        # the two directions' bytes arrive in), which sidesteps relying
        # on matching that banner's exact text.
        assert self._writer is not None
        self._writer.write(f"{self.config.password}\r\n".encode("ascii"))
        await self._writer.drain()

        deadline = asyncio.get_event_loop().time() + LOGIN_TIMEOUT
        while True:
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                raise ConnectionError("timed out waiting for login response")
            line = await asyncio.wait_for(self._readline(), timeout=remaining)
            if line is None:
                raise ConnectionError("connection closed during login")
            if line.startswith("OK"):
                self.log("login successful")
                return
            if line.startswith("FAILED") or line.startswith("Timed Out"):
                raise ConnectionError(f"login failed: {line!r}")
            # Anything else (e.g. the "Login:" banner itself) is just
            # preamble -- keep reading until a real OK/FAILED arrives.

    async def _read_loop(self) -> None:
        while True:
            line = await asyncio.wait_for(self._readline(), timeout=READ_TIMEOUT)
            if line is None:
                raise ConnectionError("EnvisaLink closed the connection")
            self._dispatch(line)

    async def _readline(self) -> str | None:
        assert self._reader is not None
        try:
            raw = await self._reader.readuntil(b"\n")
        except asyncio.IncompleteReadError:
            return None
        if not raw:
            return None
        return raw.decode("ascii", errors="replace").strip()

    def _dispatch(self, line: str) -> None:
        match = MESSAGE_RE.match(line)
        if not match:
            self.log(f"<- (unrecognized) {line}")
            return
        code, data = match.group(1).upper(), match.group(2)
        self.log(f"<- {code} {data}")
        payload: dict[str, Any] = {}
        if code == CMD_KEYPAD_UPDATE:
            payload = self._handle_keypad_update(data)
        elif code == CMD_ZONE_STATE:
            payload = self._handle_zone_state(data)
        elif code == CMD_PARTITION_STATE:
            payload = self._handle_partition_state(data)
        elif code == CMD_CID_EVENT:
            payload = self._handle_cid_event(data)
        # Every line, handled or not, is kept raw with whatever was parsed
        # from it. Only post-login lines reach here, so the password never
        # does.
        self.pusher.push(
            "alarm-tpi/messages",
            {"command": code, "data": data, "payload": payload},
            f"tpi {code}",
        )

    def _handle_keypad_update(self, data: str) -> dict[str, Any]:
        # partition,icon_bitfield_hex,zone_or_user,beep,display_text
        parts = data.split(",", 4)
        if len(parts) != 5:
            return {}
        partition_hex, icon_hex, zone_or_user, beep_hex, text = parts
        try:
            partition = int(partition_hex, 16)
            icon_bits = int(icon_hex, 16)
        except ValueError:
            return {}
        try:
            beep: int | None = int(beep_hex, 16)
        except ValueError:
            beep = None

        icons = {name: bool(icon_bits & (1 << bit)) for name, bit in ICON_BITS.items()}
        state: dict[str, Any] = {
            "icon_bits": icon_bits,
            **icons,
            "zone_or_user": zone_or_user.strip() or None,
            "beep": beep,
            # The 32-char display is two 16-char keypad lines, space padded.
            "display_text": text.strip() or None,
        }

        partition_key = str(partition)
        name = self.config.partition_map.get(partition_key, f"Partition {partition}")
        self.pusher.push(
            f"alarm-partitions/{partition_key}/keypad",
            {"name": name, **state},
            f"keypad {partition_key}",
        )

        troubles = {cond for cond, test in TROUBLE_CONDITIONS.items() if test(icons)}
        if self._last_troubles is None:
            # Baseline: post every condition's state; the API skips repeats.
            appeared, cleared = troubles, set(TROUBLE_CONDITIONS) - troubles
        else:
            appeared = troubles - self._last_troubles
            cleared = self._last_troubles - troubles
        for cond in sorted(appeared):
            self.pusher.push("alarm-trouble/log", {"condition": cond}, f"trouble {cond}")
        for cond in sorted(cleared):
            self.pusher.push(
                "alarm-trouble/log", {"condition": f"{cond}_restored"}, f"trouble {cond} restored"
            )
        self._last_troubles = troubles

        return {"partition": partition, **state}

    def _handle_zone_state(self, data: str) -> dict[str, Any]:
        # 8-byte (16 hex char) little-endian bitfield, one bit per zone
        # 1-64: byte i (hex chars [2i:2i+2]) covers zones (8i+1)..(8i+8),
        # bit b (LSB-first within that byte) = zone (8i+b+1). Verified
        # against the doc's own example: "0100000000000080" = zones 1
        # and 64 open/faulted.
        open_zones: set[int] = set()
        for byte_index in range(0, len(data), 2):
            byte_hex = data[byte_index : byte_index + 2]
            try:
                byte_val = int(byte_hex, 16)
            except ValueError:
                continue
            zone_base = (byte_index // 2) * 8
            for bit in range(8):
                if byte_val & (1 << bit):
                    open_zones.add(zone_base + bit + 1)

        payload = {"open_zones": sorted(open_zones)}
        if self._last_open_zones is None:
            # First message on this connection: this is the current
            # state, not a batch of brand-new events.
            self._last_open_zones = open_zones
            return payload

        for zone_number in sorted(open_zones - self._last_open_zones):
            self._push_zone_event(zone_number, "open")
        for zone_number in sorted(self._last_open_zones - open_zones):
            self._push_zone_event(zone_number, "restored")
        self._last_open_zones = open_zones
        return payload

    def _push_zone_event(self, zone_number: int, event: str) -> None:
        zone_key = str(zone_number)
        info = self.config.zone_map.get(zone_key, {})
        name = info.get("name", f"Zone {zone_number}")
        zone_type = info.get("type", "other")
        self.pusher.push(
            f"alarm-zones/{zone_key}/log",
            {"name": name, "zone_type": zone_type, "event": event},
            f"zone {zone_number} ({name})",
        )

    def _handle_partition_state(self, data: str) -> dict[str, Any]:
        # 8-byte hex string, one status byte per partition (1-8) -- not
        # a bitfield like zone-state; each byte IS that partition's
        # status code directly.
        statuses: dict[str, str] = {}
        for byte_index in range(0, len(data), 2):
            partition_number = str(byte_index // 2 + 1)
            byte_hex = data[byte_index : byte_index + 2].upper()
            # Unused partitions report 00; only post configured ones (or
            # any that report something), so they don't become phantom
            # "Partition N" rows.
            if partition_number not in self.config.partition_map and byte_hex == "00":
                continue
            status = PARTITION_STATUS.get(byte_hex, f"status_{byte_hex}")
            statuses[partition_number] = status
            name = self.config.partition_map.get(partition_number, f"Partition {partition_number}")
            self.pusher.push(
                f"alarm-partitions/{partition_number}/log",
                {"name": name, "status": status},
                f"partition {partition_number} ({name})",
            )
        return {"partitions": statuses}

    def _handle_cid_event(self, data: str) -> dict[str, Any]:
        # QXXXPPZZZ: qualifier (1 new event/opening, 3 restore/closing,
        # 6 still present), 3-digit Contact ID code, 2-digit partition,
        # 3-digit zone or user number.
        raw = data.strip()
        if len(raw) != 9 or not raw.isdigit():
            return {}
        event = {
            "qualifier": int(raw[0]),
            "code": int(raw[1:4]),
            "partition": int(raw[4:6]),
            "zone_or_user": int(raw[6:9]),
        }
        self.pusher.push("alarm-cid/events", {**event, "raw": raw}, f"cid {raw}")
        return event


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stream alarm zone/partition/trouble events from an "
        "EnvisaLink module into sensors-backend-fastapi."
    )
    parser.add_argument(
        "-v", "--verbose", action="store_true", help="print each event as it's pushed"
    )
    parser.add_argument("--env-file", default=".env", help="path to the .env file (default .env)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    config = Config.from_env(args.env_file, args.verbose)
    client = EnvisalinkClient(config)
    try:
        asyncio.run(client.run())
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
