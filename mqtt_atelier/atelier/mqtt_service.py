"""Paho MQTT 5 client, discovery reconciler, and bounded live message buffer."""

from __future__ import annotations

import asyncio
import base64
import copy
import json
import ssl
import time
from collections import deque
from typing import Any

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion, MQTTProtocolVersion
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from .discovery import (
    ValidationError,
    canonical,
    clean_topic,
    config_hash,
    discovery_topic,
    parse_discovery_topic,
    valid_subscription,
)
from .events import EventHub
from .store import Store, now_ms


def _reason_ok(reason: Any) -> bool:
    if isinstance(reason, int):
        return reason == 0
    try:
        return not reason.is_failure
    except AttributeError:
        return int(reason) == 0


class MQTTService:
    def __init__(self, store: Store, hub: EventHub):
        self.store = store
        self.hub = hub
        self.loop: asyncio.AbstractEventLoop | None = None
        self.client: mqtt.Client | None = None
        self._generation = 0
        self._settings: dict[str, Any] = copy.deepcopy(store.settings)
        self._stopping = False
        self.messages: deque[dict[str, Any]] = deque(maxlen=int(store.settings.get("buffer_size", 1000)))
        self.external_discoveries: dict[str, dict[str, Any]] = {}
        self._seq = 0
        self._publish_lock = asyncio.Lock()
        self.stats = {
            "received": 0,
            "published": 0,
            "bytes_received": 0,
            "bytes_published": 0,
            "reconnects": 0,
        }
        self.status: dict[str, Any] = {
            "state": "unconfigured",
            "connected": False,
            "host": "",
            "port": 1883,
            "client_id": "",
            "protocol": "mqttv5",
            "transport": "tcp",
            "last_connected_at": None,
            "last_disconnected_at": None,
            "last_error": "",
            "session_present": False,
        }

    def bind(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop

    @property
    def prefix(self) -> str:
        return (self._settings.get("discovery_prefix") or "homeassistant").rstrip("/")

    async def start(self) -> None:
        self._settings = copy.deepcopy(self.store.settings)
        if self._settings.get("auto_connect", True) and self._settings.get("broker", {}).get("host"):
            await self.apply(self._settings)
        else:
            self._set_status(state="unconfigured", connected=False)

    def _set_status(self, **changes: Any) -> None:
        self.status.update(changes)
        evt = {"type": "broker_status", "data": self.public_status()}
        try:
            asyncio.get_running_loop()
            self.hub.publish_in_loop(evt)
        except RuntimeError:
            self.hub.publish_threadsafe(evt)
        if self.loop and self.loop.is_running():
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                self.hub.publish_threadsafe(evt)

    def public_status(self) -> dict[str, Any]:
        return {**self.status, **self.stats, "subscriptions": sorted(self.store.data.get("subscriptions", {}))}

    async def apply(self, settings: dict[str, Any]) -> None:
        """Reconnect using a new immutable settings snapshot."""
        self._generation += 1
        gen = self._generation
        await self._stop_client()
        self._settings = copy.deepcopy(settings)
        size = max(50, min(10000, int(settings.get("buffer_size", 1000) or 1000)))
        if self.messages.maxlen != size:
            self.messages = deque(list(self.messages)[-size:], maxlen=size)
        b = self._settings["broker"]
        self.status.update({
            "host": b.get("host", ""), "port": int(b.get("port", 1883) or 1883),
            "client_id": b.get("client_id", ""), "protocol": b.get("protocol", "mqttv5"),
            "transport": b.get("transport", "tcp"), "last_error": "",
            "connected": False, "state": "connecting", "session_present": False,
        })
        if not b.get("host"):
            self._set_status(state="unconfigured", connected=False)
            return
        if not settings.get("auto_connect", True):
            self._set_status(state="disconnected", connected=False)
            return
        self.hub.publish_in_loop({"type": "broker_status", "data": self.public_status()})
        try:
            protocol = MQTTProtocolVersion.MQTTv5 if b.get("protocol", "mqttv5") == "mqttv5" else MQTTProtocolVersion.MQTTv311
            transport = "websockets" if b.get("transport") == "websockets" else "tcp"
            client = mqtt.Client(
                callback_api_version=CallbackAPIVersion.VERSION2,
                client_id=b.get("client_id") or None,
                protocol=protocol,
                transport=transport,
                reconnect_on_failure=True,
            )
            if b.get("username"):
                client.username_pw_set(b.get("username"), b.get("password") or None)
            if transport == "websockets":
                path = b.get("ws_path") or "/mqtt"
                try:
                    headers = json.loads(b.get("ws_headers") or "{}")
                    if not isinstance(headers, dict):
                        raise ValueError
                except ValueError:
                    raise ValueError("WebSocket headers 必须是 JSON 对象")
                client.ws_set_options(path=path, headers=headers)
            tls = b.get("tls") or {}
            if tls.get("enabled"):
                version_name = tls.get("tls_version") or "TLSv1_2"
                tls_version = getattr(ssl, "PROTOCOL_" + version_name.replace(".", "_"), ssl.PROTOCOL_TLS_CLIENT)
                client.tls_set(
                    ca_certs=tls.get("ca_certs") or None,
                    certfile=tls.get("certfile") or None,
                    keyfile=tls.get("keyfile") or None,
                    cert_reqs=ssl.CERT_NONE if tls.get("insecure") else ssl.CERT_REQUIRED,
                    tls_version=tls_version,
                    keyfile_password=tls.get("keyfile_password") or None,
                )
                if tls.get("insecure"):
                    client.tls_insecure_set(True)
            client.on_connect = self._on_connect
            client.on_disconnect = self._on_disconnect
            client.on_message = self._on_message
            client.on_connect_fail = self._on_connect_fail
            client.reconnect_delay_set(min_delay=1, max_delay=30)
            # A connected-socket failure is surfaced; connect_async lets Paho retry.
            client.connect_async(b["host"], int(b.get("port", 1883) or 1883), int(b.get("keepalive", 60) or 60))
            client.loop_start()
            self.client = client
            if gen != self._generation:
                # A newer apply won the race while this client was being created.
                await self._stop_client()
                return
        except Exception as err:
            self.status.update({"state": "error", "connected": False, "last_error": str(err)})
            self.hub.publish_in_loop({"type": "broker_status", "data": self.public_status()})

    async def _stop_client(self) -> None:
        client, self.client = self.client, None
        if client is not None:
            try:
                client.disconnect()
            except Exception:
                pass
            try:
                await asyncio.to_thread(client.loop_stop)
            except Exception:
                pass
            try:
                client.on_message = None
                client.on_connect = None
                client.on_disconnect = None
            except Exception:
                pass

    async def disconnect(self) -> None:
        self._generation += 1
        await self._stop_client()
        self._set_status(state="disconnected", connected=False)

    async def reconnect(self) -> None:
        settings = copy.deepcopy(self.store.settings)
        self._settings = settings
        await self.apply(settings)

    async def shutdown(self) -> None:
        self._generation += 1
        await self._stop_client()

    # ----- paho callbacks (run in Paho's network thread) -----
    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if client is not self.client:
            return
        if not _reason_ok(reason_code):
            self.status.update({"connected": False, "state": "reconnecting", "last_error": f"Broker 拒绝连接: {reason_code}"})
            self.hub.publish_threadsafe({"type": "broker_status", "data": self.public_status()})
            return
        if self.status.get("_was_connected"):
            self.stats["reconnects"] += 1
        self.status.update({
            "state": "connected", "connected": True, "last_error": "",
            "last_connected_at": now_ms(), "_was_connected": True,
            "session_present": bool(getattr(flags, "session_present", False)),
        })
        filters: dict[str, int] = {}
        for pattern in [f"{self.prefix}/+/+/config", f"{self.prefix}/+/+/+/config"]:
            filters[pattern] = 0
        for pattern, qos in self.store.data.get("subscriptions", {}).items():
            try:
                filters[valid_subscription(pattern)] = max(filters.get(pattern, 0), min(2, max(0, int(qos))))
            except (ValidationError, ValueError, TypeError):
                continue
        if filters:
            try:
                client.subscribe([(topic, qos) for topic, qos in filters.items()])
            except Exception as err:
                self.status["last_error"] = f"订阅失败: {err}"
        self.hub.publish_threadsafe({"type": "broker_status", "data": self.public_status()})
        self.loop.call_soon_threadsafe(lambda: asyncio.create_task(self.reconcile()))

    def _on_connect_fail(self, client, userdata):
        if client is not self.client:
            return
        self.status.update({"connected": False, "state": "reconnecting", "last_error": "无法连接 Broker，正在自动重试"})
        self.hub.publish_threadsafe({"type": "broker_status", "data": self.public_status()})

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties=None):
        if client is not self.client:
            return
        self.status.update({
            "connected": False, "last_disconnected_at": now_ms(),
            "state": "disconnected" if _reason_ok(reason_code) else "reconnecting",
            "last_error": "" if _reason_ok(reason_code) else f"连接中断: {reason_code}",
        })
        self.hub.publish_threadsafe({"type": "broker_status", "data": self.public_status()})

    def _on_message(self, client, userdata, message):
        if client is not self.client:
            return
        raw: bytes = message.payload or b""
        msg = {
            "ts": now_ms(), "topic": message.topic,
            "payload": raw.decode("utf-8", errors="replace"), "hex": raw.hex(),
            "bytes": len(raw), "qos": int(message.qos), "retain": bool(message.retain),
            "dup": bool(message.dup),
        }
        self.loop.call_soon_threadsafe(self._accept_message, msg, raw)

    # ----- event-loop side -----
    def _accept_message(self, msg: dict[str, Any], raw: bytes) -> None:
        self._seq += 1
        msg["id"] = self._seq
        self.messages.append(msg)
        self.stats["received"] += 1
        self.stats["bytes_received"] += len(raw)
        self.hub.publish_in_loop({"type": "message", "data": msg})
        parsed = parse_discovery_topic(msg["topic"], self.prefix)
        if parsed:
            asyncio.create_task(self._accept_discovery(msg["topic"], parsed, raw, msg["retain"]))

    async def _accept_discovery(self, topic: str, parsed: dict[str, Any], raw: bytes, retain: bool = False) -> None:
        if raw:
            try:
                cfg = json.loads(raw.decode("utf-8"))
                if not isinstance(cfg, dict):
                    raise ValueError("not an object")
            except (ValueError, UnicodeDecodeError):
                self.external_discoveries.pop(topic, None)
                self.hub.publish_in_loop({"type": "discoveries"})
                return
        else:
            cfg = None
        own = None
        for rec in self.store.data["discoveries"].values():
            if discovery_topic(self.prefix, rec["component"], rec["object_id"], rec.get("node_id")) == topic:
                own = rec
                break
        if cfg is None:
            self.external_discoveries.pop(topic, None)
            self.hub.publish_in_loop({"type": "discoveries"})
            return
        h = config_hash(cfg)
        self.external_discoveries[topic] = {
            "topic": topic, **parsed, "config": cfg, "received_at": now_ms(),
            "hash": h, "retain": bool(retain),
            "bytes": len(raw), "managed": own is not None,
        }
        if (
            own is not None
            and own.get("enabled", True)
            and own.get("published_hash") == h
            and config_hash(own.get("config", {})) == h
        ):
            if own.get("state") != "synced":
                own["state"] = "synced"
                own["last_error"] = ""
                try:
                    await self.store.save()
                except OSError:
                    pass
                self.hub.publish_in_loop({"type": "discovery", "data": self.public_record(own)})
        self.hub.publish_in_loop({"type": "discoveries"})

    def public_record(self, rec: dict[str, Any]) -> dict[str, Any]:
        copy_rec = copy.deepcopy(rec)
        copy_rec["discovery_topic"] = discovery_topic(self.prefix, rec["component"], rec["object_id"], rec.get("node_id"))
        copy_rec["payload"] = rec.get("config")
        return copy_rec

    async def reconcile(self) -> None:
        if not self.status.get("connected"):
            return
        # Publish a stable snapshot. New changes made during reconcile are handled by their API call.
        for rid in list(self.store.data["discoveries"]):
            if not self.status.get("connected"):
                break
            rec = self.store.data["discoveries"].get(rid)
            if not rec or not rec.get("enabled", True):
                continue
            try:
                await self.publish_discovery(rid, emit=False)
            except Exception:
                continue
        self.hub.publish_in_loop({"type": "discoveries"})

    async def publish_discovery(self, rid: str, *, emit: bool = True) -> dict[str, Any]:
        rec = copy.deepcopy(self.store.data["discoveries"].get(rid))
        if rec is None:
            raise KeyError(rid)
        if not self.status.get("connected"):
            raise RuntimeError("MQTT 尚未连接")
        topic = discovery_topic(self.prefix, rec["component"], rec["object_id"], rec.get("node_id"))
        payload = canonical(rec["config"]).encode("utf-8")
        h = config_hash(rec["config"])
        old_topic = rec.get("published_topic")
        try:
            async with self._publish_lock:
                if old_topic and old_topic != topic:
                    await asyncio.to_thread(self._publish_sync, old_topic, b"", 1, True, None)
                await asyncio.to_thread(self._publish_sync, topic, payload, 1, True, None)
            self.stats["published"] += 1
            self.stats["bytes_published"] += len(payload)
            rec.update({"state": "synced", "last_error": "", "published_topic": topic,
                        "published_hash": h, "last_published_at": now_ms()})
            # The broker echo may have arrived first; keep the canonical flags.
            self.external_discoveries[topic] = {
                "topic": topic, "component": rec["component"], "object_id": rec["object_id"],
                "node_id": rec.get("node_id"), "config": rec["config"], "received_at": now_ms(),
                "hash": h, "retain": True, "bytes": len(payload), "managed": True,
            }
        except Exception as err:
            rec.update({"state": "error", "last_error": str(err)})
            await self._store_record(rid, rec, emit=emit)
            raise
        await self._store_record(rid, rec, emit=emit)
        return self.public_record(rec)

    async def _store_record(self, rid: str, rec: dict[str, Any], *, emit: bool = True) -> None:
        def mutate(data):
            current = data["discoveries"].get(rid)
            if current is None:
                return None
            # Do not overwrite a concurrent edit that happened while the publish waited.
            if current.get("updated_at") != rec.get("updated_at") and current.get("updated_at") is not None:
                return current
            data["discoveries"][rid] = rec
            return rec
        stored = await self.store.mutate(mutate)
        if stored is not None and emit:
            self.hub.publish_in_loop({"type": "discovery", "data": self.public_record(stored)})

    def _publish_sync(self, topic: str, payload: bytes, qos: int, retain: bool, properties: Properties | None):
        client = self.client
        if client is None or not self.status.get("connected"):
            raise RuntimeError("MQTT 尚未连接")
        info = client.publish(topic, payload=payload, qos=qos, retain=retain, properties=properties)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"发布失败，MQTT 错误码 {info.rc}")
        try:
            info.wait_for_publish(timeout=8)
        except (ValueError, RuntimeError) as err:
            raise RuntimeError(f"等待 Broker 确认超时: {err}") from err
        if not info.is_published():
            raise RuntimeError("Broker 未确认消息")
        return info.mid

    async def remove_discovery(self, rid: str) -> None:
        rec = copy.deepcopy(self.store.data["discoveries"].get(rid))
        if rec is None:
            raise KeyError(rid)
        old_topic = rec.get("published_topic") or discovery_topic(self.prefix, rec["component"], rec["object_id"], rec.get("node_id"))
        if self.status.get("connected"):
            try:
                async with self._publish_lock:
                    await asyncio.to_thread(self._publish_sync, old_topic, b"", 1, True, None)
                self.stats["published"] += 1
            except Exception as err:
                rec.update({"state": "error", "last_error": str(err)})
                await self._store_record(rid, rec)
                raise
        self.external_discoveries.pop(old_topic, None)

    async def publish(self, payload: dict[str, Any]) -> dict[str, Any]:
        topic = clean_topic(payload.get("topic"))
        encoding = payload.get("encoding") or "utf-8"
        text = payload.get("payload", "")
        if not isinstance(text, str):
            text = str(text)
        try:
            if encoding == "hex":
                data = bytes.fromhex("".join(text.split()))
            elif encoding == "base64":
                data = base64.b64decode(text)
            else:
                data = text.encode("utf-8")
            qos = int(payload.get("qos", 0))
        except (ValueError, TypeError) as err:
            raise ValidationError(f"无法按 {encoding} 解码 payload: {err}")
        if qos not in (0, 1, 2):
            raise ValidationError("QoS 必须是 0、1 或 2")
        retain = bool(payload.get("retain", False))
        props = self._build_properties(payload.get("properties") or {})
        async with self._publish_lock:
            mid = await asyncio.to_thread(self._publish_sync, topic, data, qos, retain, props)
        self.stats["published"] += 1
        self.stats["bytes_published"] += len(data)
        self.hub.publish_in_loop({"type": "broker_status", "data": self.public_status()})
        return {"ok": True, "mid": mid, "topic": topic, "bytes": len(data), "qos": qos, "retain": retain}

    def _build_properties(self, raw: dict[str, Any]) -> Properties | None:
        if not raw:
            return None
        if self.status.get("protocol") != "mqttv5":
            raise ValidationError("MQTT 5 属性仅支持 mqttv5 连接")
        if not isinstance(raw, dict):
            raise ValidationError("properties 必须是 JSON 对象")
        props = Properties(PacketTypes.PUBLISH)
        allowed = {
            "payload_format_indicator": int, "message_expiry_interval": int,
            "content_type": str, "response_topic": str, "correlation_data": str,
        }
        for key, value in raw.items():
            if value in (None, "", []):
                continue
            if key == "user_properties":
                if not isinstance(value, list):
                    raise ValidationError("user_properties 应为 [[key, value], ...]")
                props.UserProperty = [[str(k), str(v)] for k, v in value]
            elif key in allowed:
                if key == "correlation_data":
                    setattr(props, key, value.encode("utf-8") if isinstance(value, str) else bytes(value))
                else:
                    try:
                        setattr(props, key, allowed[key](value))
                    except (TypeError, ValueError) as err:
                        raise ValidationError(f"无效的 MQTT 属性 {key}: {err}")
            else:
                raise ValidationError(f"不支持的 MQTT 属性: {key}")
        return props

    async def clear_retained(self, topic: Any) -> dict[str, Any]:
        topic = clean_topic(topic)
        async with self._publish_lock:
            mid = await asyncio.to_thread(self._publish_sync, topic, b"", 1, True, None)
        self.stats["published"] += 1
        self.hub.publish_in_loop({"type": "broker_status", "data": self.public_status()})
        return {"ok": True, "mid": mid, "topic": topic}

    async def add_subscription(self, pattern: Any, qos: Any = 0) -> dict[str, Any]:
        pattern = valid_subscription(pattern)
        qos = int(qos)
        if qos not in (0, 1, 2):
            raise ValidationError("QoS 必须是 0、1 或 2")

        def mutate(data):
            data["subscriptions"][pattern] = qos
            return dict(data["subscriptions"])

        subs = await self.store.mutate(mutate)
        self._settings["subscriptions"] = subs
        if self.status.get("connected") and self.client is not None:
            try:
                res, mid = self.client.subscribe(pattern, qos=qos)
                if res != mqtt.MQTT_ERR_SUCCESS:
                    raise RuntimeError(f"订阅失败，MQTT 错误码 {res}")
            except Exception:
                # Keep the subscription persisted; reconnect will apply it again.
                pass
        self.hub.publish_in_loop({"type": "subscriptions", "data": subs})
        return subs

    async def remove_subscription(self, pattern: str) -> dict[str, Any]:
        def mutate(data):
            data["subscriptions"].pop(pattern, None)
            return dict(data["subscriptions"])

        subs = await self.store.mutate(mutate)
        self._settings["subscriptions"] = subs
        if self.status.get("connected") and self.client is not None:
            try:
                self.client.unsubscribe(pattern)
            except Exception:
                pass
        self.hub.publish_in_loop({"type": "subscriptions", "data": subs})
        return subs

    def list_messages(self, limit: int = 200) -> list[dict[str, Any]]:
        limit = max(1, min(2000, int(limit)))
        return list(self.messages)[-limit:]

    def clear_messages(self) -> None:
        self.messages.clear()
        self.hub.publish_in_loop({"type": "messages_cleared"})

    def external_list(self, limit: int = 1000) -> list[dict[str, Any]]:
        return sorted(self.external_discoveries.values(), key=lambda x: x["topic"])[:limit]

    async def refresh_external(self) -> None:
        """Ask the broker to replay retained discovery configs."""
        if self.status.get("connected") and self.client is not None:
            self.external_discoveries.clear()
            self.client.subscribe([(f"{self.prefix}/+/+/config", 0), (f"{self.prefix}/+/+/+/config", 0)])

    def diagnostics(self) -> dict[str, Any]:
        return {
            "status": self.public_status(),
            "subscriptions": [
                {"topic": f"{self.prefix}/+/+/config", "internal": True},
                {"topic": f"{self.prefix}/+/+/+/config", "internal": True},
                *[{"topic": k, "qos": v, "internal": False} for k, v in self.store.data.get("subscriptions", {}).items()],
            ],
            "buffer": {"used": len(self.messages), "capacity": self.messages.maxlen},
            "external_discoveries": len(self.external_discoveries),
            "timestamp": now_ms(),
        }
