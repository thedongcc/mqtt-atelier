"""HTTP API, Home Assistant Ingress frontend host, and live WebSocket events."""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import os
import re
from pathlib import Path
from typing import Any

from aiohttp import web

from . import __version__
from .catalog import catalog, component_meta
from .discovery import (
    ValidationError,
    normalize_config,
    slugify,
    validate_slug,
    valid_subscription,
)
from .ha import HAApiError, HomeAssistant
from .mqtt_service import MQTTService
from .store import Store, new_id, now_ms
from .yaml_import import read_ha_yaml

log = logging.getLogger("mqtt_atelier")


def _json_error(message: str, status: int = 400, details: Any = None) -> web.Response:
    error: dict[str, Any] = {"message": message}
    if details is not None:
        error["details"] = details
    return web.json_response({"error": error}, status=status)


@web.middleware
async def error_middleware(request: web.Request, handler):
    try:
        return await handler(request)
    except ValidationError as err:
        return _json_error(str(err), 400)
    except HAApiError as err:
        status = err.status if 400 <= err.status < 500 else 502
        if err.status in (401, 403, 404, 409, 422):
            status = err.status
        return _json_error(err.message, status, err.details)
    except KeyError as err:
        if request.path.startswith("/api/"):
            return _json_error(f"未找到资源: {err.args[0] if err.args else ''}", 404)
        raise
    except web.HTTPException as err:
        if request.path.startswith("/api/"):
            return _json_error(err.reason or "请求失败", err.status)
        raise
    except (RuntimeError, ConnectionError) as err:
        return _json_error(str(err), 409)
    except (ValueError, TypeError) as err:
        return _json_error(str(err), 400)
    except Exception:
        log.exception("Unhandled error in %s %s", request.method, request.path)
        if request.path.startswith("/api/"):
            return _json_error("服务器内部错误，请查看 add-on 日志", 500)
        raise


def _strict_bool(value: Any, label: str) -> bool:
    if not isinstance(value, bool):
        raise ValidationError(f"{label} 必须是布尔值")
    return value


def _int_in(value: Any, label: str, low: int, high: int) -> int:
    if isinstance(value, bool):
        raise ValidationError(f"{label} 必须是整数")
    try:
        number = int(value)
    except (TypeError, ValueError):
        raise ValidationError(f"{label} 必须是整数")
    if number < low or number > high:
        raise ValidationError(f"{label} 必须在 {low}–{high} 之间")
    return number


def _str_field(value: Any, label: str, max_len: int = 500) -> str:
    if not isinstance(value, str):
        raise ValidationError(f"{label} 必须是字符串")
    if len(value) > max_len:
        raise ValidationError(f"{label} 过长")
    return value


def _automation_id(value: Any) -> str:
    text = str(value or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,119}", text):
        raise ValidationError("自动化 ID 只能包含字母、数字、下划线和连字符，且不能以 _ 或 - 开头")
    return text


def create_app(
    store: Store,
    hub,
    mqtt: MQTTService,
    ha: HomeAssistant,
    *,
    static_dir: str | Path | None = None,
) -> web.Application:
    app = web.Application(middlewares=[error_middleware], client_max_size=2 * 1024 * 1024)
    app["store"] = store
    app["hub"] = hub
    app["mqtt"] = mqtt
    app["ha"] = ha
    static_path = Path(static_dir or os.environ.get("ATELIER_STATIC_DIR") or Path(__file__).resolve().parent.parent / "static")

    async def body(request: web.Request) -> dict[str, Any]:
        try:
            data = await request.json()
        except (ValueError, json.JSONDecodeError):
            raise ValidationError("请求体必须是有效的 JSON")
        if not isinstance(data, dict):
            raise ValidationError("请求体必须是 JSON 对象")
        return data

    def session(request: web.Request) -> dict[str, Any]:
        ingress = bool(request.headers.get("X-Ingress-Path") or request.headers.get("X-Remote-User-Id"))
        name = request.headers.get("X-Remote-User-Display-Name") or request.headers.get("X-Remote-User-Name") or ""
        return {"ingress": ingress, "user": {"name": name, "id": request.headers.get("X-Remote-User-Id", "")}, "version": __version__}

    async def health(_: web.Request):
        return web.json_response({"ok": True, "version": __version__, "mqtt": mqtt.status["state"]})

    async def get_session(request):
        return web.json_response(session(request))

    async def bootstrap(request):
        return web.json_response({
            "version": __version__,
            "session": session(request),
            "catalog": catalog(),
            "settings": store.public_settings(),
            "broker": mqtt.public_status(),
            "discoveries": [mqtt.public_record(rec) for rec in store.data["discoveries"].values()],
            "external": mqtt.external_list(),
            "messages": mqtt.list_messages(200),
            "subscriptions": store.data.get("subscriptions", {}),
            "ha_status": await ha.status(),
            "diagnostics": mqtt.diagnostics(),
        })

    async def get_settings(_: web.Request):
        return web.json_response({"settings": store.public_settings(), "broker": mqtt.public_status()})

    async def put_settings(request):
        data = await body(request)
        if "broker" in data and not isinstance(data["broker"], dict):
            raise ValidationError("broker 必须是对象")
        if "homeassistant" in data and not isinstance(data["homeassistant"], dict):
            raise ValidationError("homeassistant 必须是对象")
        if "buffer_size" in data:
            _int_in(data["buffer_size"], "消息缓冲区大小", 50, 5000)
        if "auto_connect" in data:
            _strict_bool(data["auto_connect"], "auto_connect")
        if "discovery_prefix" in data:
            prefix = _str_field(data["discovery_prefix"], "发现前缀", 200).strip("/")
            if not prefix or any(not level or "+" in level or "#" in level for level in prefix.split("/")):
                raise ValidationError("发现前缀不能为空，且不能包含通配符 + 或 #")
        need_reconnect = "broker" in data or "discovery_prefix" in data or "auto_connect" in data

        def mutate(state):
            settings = state["settings"]
            old = copy.deepcopy(settings)
            if "discovery_prefix" in data:
                settings["discovery_prefix"] = data["discovery_prefix"].strip("/")
            if "buffer_size" in data:
                settings["buffer_size"] = int(data["buffer_size"])
            if "auto_connect" in data:
                settings["auto_connect"] = data["auto_connect"]
            if "homeassistant" in data:
                incoming = data["homeassistant"]
                current_ha = settings.setdefault("homeassistant", {"url": "http://supervisor/core", "token": ""})
                if "url" in incoming:
                    url = _str_field(incoming["url"], "Home Assistant URL").strip().rstrip("/")
                    if not re.match(r"^https?://[^\s/]+", url):
                        raise ValidationError("Home Assistant URL 必须以 http:// 或 https:// 开头")
                    current_ha["url"] = url
                if incoming.get("clear_token"):
                    current_ha["token"] = ""
                elif isinstance(incoming.get("token"), str) and incoming["token"]:
                    current_ha["token"] = incoming["token"]
            if "broker" in data:
                incoming = data["broker"]
                cur = settings["broker"]
                for field in ("username", "client_id", "ws_path"):
                    if field in incoming:
                        cur[field] = _str_field(incoming[field], field)
                if "host" in incoming:
                    host = _str_field(incoming["host"], "Broker 地址").strip()
                    if "://" in host or "/" in host or any(ch.isspace() for ch in host):
                        raise ValidationError("Broker 地址只填写主机名或 IP，不要包含协议或路径")
                    cur["host"] = host
                if "port" in incoming:
                    cur["port"] = _int_in(incoming["port"], "端口", 1, 65535)
                if "keepalive" in incoming:
                    cur["keepalive"] = _int_in(incoming["keepalive"], "Keepalive", 5, 3600)
                if "protocol" in incoming:
                    if incoming["protocol"] not in ("mqttv5", "mqttv311"):
                        raise ValidationError("协议必须是 mqttv5 或 mqttv311")
                    cur["protocol"] = incoming["protocol"]
                if "transport" in incoming:
                    if incoming["transport"] not in ("tcp", "websockets"):
                        raise ValidationError("传输方式必须是 tcp 或 websockets")
                    cur["transport"] = incoming["transport"]
                if "ws_headers" in incoming:
                    headers = _str_field(incoming["ws_headers"], "WebSocket 请求头", 8000)
                    try:
                        parsed = json.loads(headers or "{}")
                        if not isinstance(parsed, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in parsed.items()):
                            raise ValueError
                    except ValueError:
                        raise ValidationError("WebSocket 请求头必须是字符串键值组成的 JSON 对象")
                    cur["ws_headers"] = headers or "{}"
                if incoming.get("clear_password"):
                    cur["password"] = ""
                elif isinstance(incoming.get("password"), str) and incoming["password"]:
                    cur["password"] = incoming["password"]
                if "tls" in incoming:
                    if not isinstance(incoming["tls"], dict):
                        raise ValidationError("tls 必须是对象")
                    tls_in = incoming["tls"]
                    tls = cur["tls"]
                    for field in ("ca_certs", "certfile", "keyfile", "tls_version"):
                        if field in tls_in:
                            tls[field] = _str_field(tls_in[field], field)
                    if tls["tls_version"] not in ("TLSv1_2", "TLSv1_3"):
                        raise ValidationError("TLS 版本仅支持 TLSv1_2 或 TLSv1_3")
                    if "insecure" in tls_in:
                        tls["insecure"] = _strict_bool(tls_in["insecure"], "insecure")
                    if "enabled" in tls_in:
                        tls["enabled"] = _strict_bool(tls_in["enabled"], "TLS enabled")
                    if tls_in.get("clear_keyfile_password"):
                        tls["keyfile_password"] = ""
                    elif isinstance(tls_in.get("keyfile_password"), str) and tls_in["keyfile_password"]:
                        tls["keyfile_password"] = tls_in["keyfile_password"]
            return old != settings

        changed = await store.mutate(mutate)
        broker_changed = changed and need_reconnect
        if broker_changed:
            await mqtt.apply(store.settings)
        hub.publish_in_loop({"type": "settings", "data": store.public_settings()})
        return web.json_response({"settings": store.public_settings(), "broker": mqtt.public_status(), "reconnected": broker_changed})

    async def get_broker(_: web.Request):
        return web.json_response(mqtt.public_status())

    async def reconnect_broker(_: web.Request):
        await mqtt.reconnect()
        return web.json_response(mqtt.public_status())

    async def disconnect_broker(_: web.Request):
        await mqtt.disconnect()
        return web.json_response(mqtt.public_status())

    async def publish_message(request):
        result = await mqtt.publish(await body(request))
        return web.json_response(result)

    async def clear_retained(request):
        data = await body(request)
        return web.json_response(await mqtt.clear_retained(data.get("topic")))

    async def get_messages(request):
        try:
            limit = int(request.query.get("limit", "500"))
        except ValueError:
            raise ValidationError("limit 必须是整数")
        return web.json_response({"messages": mqtt.list_messages(limit), "broker": mqtt.public_status()})

    async def delete_messages(_: web.Request):
        mqtt.clear_messages()
        return web.json_response({"ok": True})

    async def get_subscriptions(_: web.Request):
        return web.json_response({"subscriptions": store.data.get("subscriptions", {})})

    async def add_subscription(request):
        data = await body(request)
        subs = await mqtt.add_subscription(data.get("pattern"), data.get("qos", 0))
        return web.json_response({"ok": True, "subscriptions": subs})

    async def delete_subscription(request):
        pattern = request.query.get("pattern", "")
        if not pattern:
            raise ValidationError("缺少 pattern")
        subs = await mqtt.remove_subscription(pattern)
        return web.json_response({"ok": True, "subscriptions": subs})

    def public_records() -> dict[str, Any]:
        return {
            "managed": [mqtt.public_record(rec) for rec in store.data["discoveries"].values()],
            "external": mqtt.external_list(),
            "prefix": mqtt.prefix,
        }

    async def get_discoveries(_: web.Request):
        return web.json_response(public_records())

    async def yaml_import_preview(_: web.Request):
        preview = await asyncio.to_thread(read_ha_yaml)
        managed = {(rec.get("component"), rec.get("object_id")) for rec in store.data["discoveries"].values()}
        for item in preview["entities"]:
            item["already_managed"] = (item["component"], item["object_id"]) in managed
        return web.json_response(preview)

    async def refresh_discoveries(_: web.Request):
        await mqtt.refresh_external()
        return web.json_response({"ok": True})

    def _prepare_discovery(data: dict[str, Any], existing: dict[str, Any] | None = None) -> dict[str, Any]:
        component = str(data.get("component") or (existing or {}).get("component") or "").strip()
        meta = component_meta(component)
        if meta is None:
            raise ValidationError("未知的 MQTT 发现组件")
        raw_id = data.get("object_id", (existing or {}).get("object_id", ""))
        object_id = str(raw_id or "").strip()
        if not object_id and "name" in data:
            object_id = slugify(data["name"])
        object_id = validate_slug(object_id or "mqtt_device")
        node_raw = data.get("node_id", (existing or {}).get("node_id"))
        node_id = validate_slug(node_raw) if node_raw not in (None, "") else None
        config_in = data.get("config", (existing or {}).get("config", {}))
        if not isinstance(config_in, dict):
            raise ValidationError("config 必须是 JSON 对象")
        config = normalize_config(component, config_in)
        enabled = data.get("enabled", (existing or {}).get("enabled", True))
        enabled = _strict_bool(enabled, "enabled")
        return {"component": component, "object_id": object_id, "node_id": node_id, "config": config, "enabled": enabled}

    def _check_identity_collision(prepared: dict[str, Any], own_id: str | None = None) -> None:
        for rid, rec in store.data["discoveries"].items():
            if rid == own_id:
                continue
            if (rec.get("component"), rec.get("object_id"), rec.get("node_id")) == (
                prepared["component"], prepared["object_id"], prepared["node_id"]
            ):
                raise HAApiError("相同组件、对象 ID 和节点 ID 的发现已存在，请使用不同 ID 或编辑已有项", 409)

    async def create_discovery(request):
        data = await body(request)
        prepared = _prepare_discovery(data)
        _check_identity_collision(prepared)
        rid = new_id("dev")
        timestamp = now_ms()
        rec = {
            "id": rid, **prepared, "state": "pending" if prepared["enabled"] else "disabled",
            "published_topic": None, "published_hash": None, "last_published_at": None,
            "last_error": "", "created_at": timestamp, "updated_at": timestamp,
        }

        def add(state):
            state["discoveries"][rid] = rec

        await store.mutate(add)
        hub.publish_in_loop({"type": "discoveries"})
        if rec["enabled"] and mqtt.status.get("connected"):
            try:
                rec = await mqtt.publish_discovery(rid)
            except Exception:
                rec = mqtt.public_record(store.data["discoveries"][rid])
        rec = mqtt.public_record(store.data["discoveries"][rid])
        return web.json_response({"discovery": rec}, status=201)

    async def update_discovery(request):
        rid = request.match_info["rid"]
        if rid not in store.data["discoveries"]:
            raise KeyError(rid)
        existing = copy.deepcopy(store.data["discoveries"][rid])
        data = await body(request)
        prepared = _prepare_discovery(data, existing)
        _check_identity_collision(prepared, rid)
        was_enabled = bool(existing.get("enabled"))
        was_published = bool(existing.get("published_topic"))
        disabling = was_enabled and not prepared["enabled"]
        if disabling and was_published:
            if not mqtt.status.get("connected"):
                raise RuntimeError("MQTT 尚未连接，无法从 Broker 撤回此发现。请等待连接恢复后再停用或删除。")
            await mqtt.remove_discovery(rid)

        def update(state):
            cur = state["discoveries"][rid]
            cur.update(prepared)
            cur["updated_at"] = now_ms()
            if not prepared["enabled"]:
                cur.update({"state": "disabled", "published_topic": None, "published_hash": None, "last_error": ""})
            elif not mqtt.status.get("connected"):
                cur.update({"state": "pending", "last_error": ""})
            else:
                cur["state"] = "pending"

        await store.mutate(update)
        if prepared["enabled"] and mqtt.status.get("connected"):
            try:
                await mqtt.publish_discovery(rid)
            except Exception:
                pass
        hub.publish_in_loop({"type": "discoveries"})
        return web.json_response({"discovery": mqtt.public_record(store.data["discoveries"][rid])})

    async def delete_discovery(request):
        rid = request.match_info["rid"]
        rec = store.data["discoveries"].get(rid)
        if rec is None:
            raise KeyError(rid)
        # A pending local definition may never have reached the broker. It can be
        # discarded offline; only a configuration known to be on the broker needs
        # an online retained-clear handshake before the local deletion.
        if rec.get("published_topic"):
            if not mqtt.status.get("connected"):
                raise RuntimeError("MQTT 尚未连接，无法从 Broker 撤回此发现。请等待连接恢复后再删除。")
            await mqtt.remove_discovery(rid)

        def remove(state):
            state["discoveries"].pop(rid, None)

        await store.mutate(remove)
        hub.publish_in_loop({"type": "discoveries"})
        return web.json_response({"ok": True, "id": rid})

    async def publish_discovery(request):
        rid = request.match_info["rid"]
        existing = store.data["discoveries"].get(rid)
        if existing is None:
            raise KeyError(rid)
        if not existing.get("enabled"):
            raise RuntimeError("此发现已停用，请先启用")
        await mqtt.publish_discovery(rid)
        return web.json_response({"discovery": mqtt.public_record(store.data["discoveries"][rid])})

    async def ha_status(_: web.Request):
        return web.json_response(await ha.status())

    async def ha_states(_: web.Request):
        return web.json_response({"states": await ha.states(), "status": await ha.status()})

    async def ha_services(_: web.Request):
        services = await ha._request("GET", "/services")
        return web.json_response({"services": services if isinstance(services, list) else []})

    async def ha_template(request):
        data = await body(request)
        template = data.get("template")
        if not isinstance(template, str) or not template.strip():
            raise ValidationError("模板不能为空")
        variables = data.get("variables")
        if variables is None:
            variables = {}
        if not isinstance(variables, dict):
            raise ValidationError("variables 必须是 JSON 对象")
        return web.json_response(await ha.render_template(template, variables))

    async def list_automations(_: web.Request):
        return web.json_response({"automations": await ha.automations()})

    async def save_automation(request):
        data = await body(request)
        config_id = _automation_id(data.get("id"))
        result = await ha.save_automation(config_id, data.get("config"))
        hub.publish_in_loop({"type": "automations"})
        return web.json_response(result)

    async def update_automation(request):
        config_id = _automation_id(request.match_info["id"])
        data = await body(request)
        result = await ha.save_automation(config_id, data.get("config", data))
        hub.publish_in_loop({"type": "automations"})
        return web.json_response(result)

    async def delete_automation(request):
        config_id = _automation_id(request.match_info["id"])
        result = await ha.delete_automation(config_id)
        hub.publish_in_loop({"type": "automations"})
        return web.json_response(result)

    async def diagnostics(_: web.Request):
        return web.json_response({
            "version": __version__, "mqtt": mqtt.diagnostics(),
            "store": {"persisted": store.path.exists(), "size": store.path.stat().st_size if store.path.exists() else 0},
            "ha": await ha.status(),
        })

    async def websocket(request):
        ws = web.WebSocketResponse(heartbeat=25, max_msg_size=512 * 1024)
        await ws.prepare(request)
        queue = hub.subscribe()
        await ws.send_json({"type": "hello", "data": {"broker": mqtt.public_status(), "version": __version__}})
        sender = None
        try:
            async def send_events():
                while not ws.closed:
                    event = await queue.get()
                    await ws.send_json(event)
            sender = asyncio.create_task(send_events())
            async for message in ws:
                if message.type == web.WSMsgType.TEXT and message.data == "ping":
                    await ws.send_json({"type": "pong"})
        except (ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            hub.unsubscribe(queue)
            if sender is not None:
                sender.cancel()
                try:
                    await sender
                except (asyncio.CancelledError, ConnectionResetError):
                    pass
        return ws

    async def index(request):
        path = static_path / "index.html"
        if not path.is_file():
            return web.Response(text="MQTT Atelier frontend is not built. Run npm run build in web/.", status=503, content_type="text/plain")
        response = web.Response(body=path.read_bytes(), content_type="text/html", charset="utf-8")
        response.headers["Cache-Control"] = "no-store"
        return response

    async def favicon(_: web.Request):
        path = static_path / "favicon.svg"
        if path.is_file():
            return web.FileResponse(path, headers={"Cache-Control": "public, max-age=3600"})
        raise web.HTTPNotFound()

    api = [
        web.get("/api/health", health), web.get("/api/session", get_session),
        web.get("/api/bootstrap", bootstrap), web.get("/api/settings", get_settings),
        web.put("/api/settings", put_settings), web.get("/api/broker/status", get_broker),
        web.post("/api/broker/reconnect", reconnect_broker), web.post("/api/broker/disconnect", disconnect_broker),
        web.post("/api/mqtt/publish", publish_message), web.post("/api/mqtt/clear-retained", clear_retained),
        web.get("/api/mqtt/messages", get_messages), web.delete("/api/mqtt/messages", delete_messages),
        web.get("/api/subscriptions", get_subscriptions), web.post("/api/subscriptions", add_subscription),
        web.delete("/api/subscriptions", delete_subscription), web.get("/api/discoveries", get_discoveries),
        web.post("/api/discoveries/refresh", refresh_discoveries), web.post("/api/discoveries", create_discovery),
        web.get("/api/yaml/import-preview", yaml_import_preview),
        web.put("/api/discoveries/{rid}", update_discovery), web.delete("/api/discoveries/{rid}", delete_discovery),
        web.post("/api/discoveries/{rid}/publish", publish_discovery),
        web.get("/api/ha/status", ha_status), web.get("/api/ha/states", ha_states),
        web.get("/api/ha/services", ha_services), web.post("/api/ha/template", ha_template),
        web.get("/api/automations", list_automations), web.post("/api/automations", save_automation),
        web.put("/api/automations/{id}", update_automation), web.delete("/api/automations/{id}", delete_automation),
        web.get("/api/diagnostics", diagnostics), web.get("/api/ws", websocket),
    ]
    app.add_routes(api)
    app.router.add_get("/", index)
    app.router.add_get("/favicon.svg", favicon)
    if (static_path / "assets").is_dir():
        app.router.add_static("/assets/", static_path / "assets", show_index=False)
    return app
