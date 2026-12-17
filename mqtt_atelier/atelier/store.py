"""Small atomic JSON store for add-on state kept under /data."""

from __future__ import annotations

import asyncio
import copy
import json
import os
import time
import uuid
from pathlib import Path
from typing import Any


def now_ms() -> int:
    return int(time.time() * 1000)


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


DEFAULT_BROKER: dict[str, Any] = {
    "host": "",
    "port": 1883,
    "username": "",
    "password": "",
    "client_id": "mqtt-atelier",
    "keepalive": 60,
    "protocol": "mqttv5",
    "transport": "tcp",
    "ws_path": "/mqtt",
    "ws_headers": "{}",
    "tls": {
        "enabled": False,
        "ca_certs": "",
        "certfile": "",
        "keyfile": "",
        "keyfile_password": "",
        "insecure": False,
        "tls_version": "TLSv1_2",
    },
}


def default_state() -> dict[str, Any]:
    return {
        "version": 1,
        "settings": {
            "broker": copy.deepcopy(DEFAULT_BROKER),
            "discovery_prefix": "homeassistant",
            "buffer_size": 1000,
            "auto_connect": True,
            "homeassistant": {"url": "http://supervisor/core", "token": ""},
        },
        "discoveries": {},
        "subscriptions": {},
        "meta": {
            "created_at": now_ms(),
            "updated_at": now_ms(),
            "first_run": True,
        },
    }


class Store:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = asyncio.Lock()
        self.data: dict[str, Any] = self._load()

    def _load(self) -> dict[str, Any]:
        had_state = False
        if self.path.exists():
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
                if not isinstance(raw, dict):
                    raise ValueError("state root must be an object")
                had_state = True
            except (OSError, ValueError):
                backup = self.path.with_suffix(".corrupt.json")
                try:
                    self.path.replace(backup)
                except OSError:
                    pass
                raw = {}
        else:
            raw = {}
        base = default_state()
        saved_settings = raw.get("settings") if isinstance(raw.get("settings"), dict) else {}
        saved_broker = saved_settings.get("broker") if isinstance(saved_settings.get("broker"), dict) else {}
        saved_tls = saved_broker.get("tls") if isinstance(saved_broker.get("tls"), dict) else {}
        base["settings"]["broker"].update({k: v for k, v in saved_broker.items() if k != "tls"})
        base["settings"]["broker"]["tls"].update(saved_tls)
        for key in ("discovery_prefix", "buffer_size", "auto_connect"):
            if key in saved_settings:
                base["settings"][key] = saved_settings[key]
        ha = saved_settings.get("homeassistant")
        if isinstance(ha, dict):
            base["settings"]["homeassistant"].update(ha)
        base["discoveries"] = raw.get("discoveries", {}) if isinstance(raw.get("discoveries"), dict) else {}
        base["subscriptions"] = raw.get("subscriptions", {}) if isinstance(raw.get("subscriptions"), dict) else {}
        if isinstance(raw.get("meta"), dict):
            base["meta"].update(raw["meta"])
        base["meta"]["first_run"] = not had_state
        # Secrets are persisted in /data only; API serializers mask them.
        return base

    def _save_sync(self, data: dict[str, Any] | None = None) -> None:
        target = self.data if data is None else data
        target.setdefault("meta", {}).update({"updated_at": now_ms(), "first_run": False})
        tmp = self.path.with_suffix(".tmp")
        payload = json.dumps(target, ensure_ascii=False, indent=2)
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, self.path)

    async def save(self) -> None:
        async with self.lock:
            await asyncio.to_thread(self._save_sync)

    async def mutate(self, fn):
        """Apply a change transactionally: validate and save a copy before swapping it in."""
        async with self.lock:
            candidate = copy.deepcopy(self.data)
            result = fn(candidate)
            await asyncio.to_thread(self._save_sync, candidate)
            self.data = candidate
            return result

    @property
    def settings(self) -> dict[str, Any]:
        return self.data["settings"]

    @property
    def broker(self) -> dict[str, Any]:
        return self.data["settings"]["broker"]

    def public_broker(self) -> dict[str, Any]:
        b = copy.deepcopy(self.broker)
        b["has_password"] = bool(b.get("password"))
        b["password"] = ""
        tls = b.setdefault("tls", {})
        tls["has_keyfile_password"] = bool(tls.get("keyfile_password"))
        tls["keyfile_password"] = ""
        return b

    def public_settings(self) -> dict[str, Any]:
        s = copy.deepcopy(self.settings)
        s["broker"] = self.public_broker()
        ha = s.setdefault("homeassistant", {"url": "http://supervisor/core", "token": ""})
        ha["has_token"] = bool(ha.get("token"))
        ha["token"] = ""
        return s

    async def import_options(self, option_path: str | Path) -> bool:
        """Import add-on options exactly once per distinct options document."""
        path = Path(option_path)
        if not path.exists():
            return False
        try:
            import hashlib
            raw_bytes = path.read_bytes()
            digest = hashlib.sha256(raw_bytes).hexdigest()
            options = json.loads(raw_bytes.decode("utf-8"))
            if not isinstance(options, dict):
                return False
        except (OSError, ValueError):
            return False
        if self.data.get("meta", {}).get("options_hash") == digest:
            return False

        def mutate(data):
            settings = data["settings"]
            for key in ("discovery_prefix", "buffer_size", "auto_connect"):
                if key in options:
                    settings[key] = options[key]
            if isinstance(options.get("broker"), dict):
                settings["broker"].update(options["broker"])
            if isinstance(options.get("broker_tls"), dict):
                settings["broker"]["tls"].update(options["broker_tls"])
            if isinstance(options.get("tls"), dict):
                settings["broker"]["tls"].update(options["tls"])
            data.setdefault("meta", {})["options_hash"] = digest

        await self.mutate(mutate)
        return True
