"""Small Home Assistant Core API client used for status and native automations."""

from __future__ import annotations

import asyncio
import copy
import os
from typing import Any
from urllib.parse import quote

import aiohttp

from .discovery import ValidationError
from .store import Store


class HAApiError(RuntimeError):
    def __init__(self, message: str, status: int = 0, details: Any = None):
        super().__init__(message)
        self.message = message
        self.status = status
        self.details = details


class HomeAssistant:
    def __init__(self, store: Store):
        self.store = store
        self._session: aiohttp.ClientSession | None = None
        self._request_lock = asyncio.Lock()

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=20, connect=5),
                headers={"Accept": "application/json"},
            )

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    def _config(self) -> tuple[str, str]:
        cfg = self.store.settings.get("homeassistant") or {}
        # The add-on receives SUPERVISOR_TOKEN from Home Assistant at runtime.
        token = cfg.get("token") or os.environ.get("SUPERVISOR_TOKEN") or os.environ.get("HASSIO_TOKEN") or ""
        # Standalone development can point at Core explicitly. Inside the add-on
        # this variable is unset and the Supervisor URL from settings is used.
        url = (os.environ.get("ATELIER_HA_URL") or cfg.get("url") or "http://supervisor/core").rstrip("/")
        if url.endswith("/api"):
            url = url[:-4]
        return url, token

    async def _request(self, method: str, path: str, payload: Any = None, *, timeout: int = 25) -> Any:
        await self.start()
        url, token = self._config()
        if not token:
            raise HAApiError("未找到 Home Assistant 访问令牌。在 add-on 内运行时会自动使用 Supervisor 令牌；本地运行时请设置 SUPERVISOR_TOKEN。", 401)
        headers = {"Authorization": f"Bearer {token}"}
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            async with self._session.request(
                method, f"{url}/api{path}", json=payload, headers=headers,
                timeout=aiohttp.ClientTimeout(total=timeout, connect=5),
            ) as response:
                raw = await response.text()
                try:
                    body = await response.json(content_type=None) if raw else None
                except ValueError:
                    body = raw[:1000]
                if response.status >= 400:
                    message = body.get("message") if isinstance(body, dict) else str(body)
                    details = body.get("errors") if isinstance(body, dict) else None
                    if response.status == 401:
                        message = "Home Assistant 认证失败，请检查访问令牌"
                    if response.status == 403:
                        message = "当前 Home Assistant 用户没有权限执行此操作"
                    if not message:
                        message = f"Home Assistant API 返回 HTTP {response.status}"
                    raise HAApiError(str(message), response.status, details)
                return body
        except HAApiError:
            raise
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as err:
            raise HAApiError(f"无法连接 Home Assistant Core API: {err}", 0)

    async def status(self) -> dict[str, Any]:
        url, token = self._config()
        result: dict[str, Any] = {"connected": False, "url": url, "error": "", "location_name": "", "version": ""}
        if not token:
            result["error"] = "未检测到 SUPERVISOR_TOKEN。在 HAOS 中安装本 add-on 后会自动连接。"
            return result
        try:
            await self._request("GET", "/")
            cfg = await self._request("GET", "/config")
            result.update({
                "connected": True,
                "location_name": cfg.get("location_name", "") if isinstance(cfg, dict) else "",
                "version": cfg.get("version", "") if isinstance(cfg, dict) else "",
                "time_zone": cfg.get("time_zone", "") if isinstance(cfg, dict) else "",
            })
        except HAApiError as err:
            result["error"] = err.message
        return result

    async def states(self) -> list[dict[str, Any]]:
        state_list = await self._request("GET", "/states")
        if not isinstance(state_list, list):
            raise HAApiError("Home Assistant /states 返回了意外格式")
        compact = []
        for item in state_list:
            attrs = item.get("attributes") or {}
            entity_id = item.get("entity_id", "")
            compact.append({
                "entity_id": entity_id,
                "state": item.get("state"),
                "name": attrs.get("friendly_name") or entity_id,
                "domain": entity_id.split(".", 1)[0] if "." in entity_id else "",
                "attributes": attrs,
                "last_changed": item.get("last_changed"),
                "last_updated": item.get("last_updated"),
            })
        return compact

    @staticmethod
    def _normalize_automation(config: Any) -> dict[str, Any]:
        if not isinstance(config, dict):
            raise ValidationError("自动化配置必须是 JSON 对象")
        cfg = copy.deepcopy(config)
        cfg.pop("id", None)
        # Accept the modern plural form (and legacy aliases) from hand-written JSON.
        for plural, singular in (("triggers", "trigger"), ("conditions", "condition"), ("actions", "action")):
            if plural not in cfg and singular in cfg:
                cfg[plural] = cfg.pop(singular)
            elif plural in cfg and singular in cfg:
                # Do not send both forms: HA prefers plural and rejects ambiguous definitions.
                cfg.pop(singular)
        if not isinstance(cfg.get("triggers"), list) or not cfg["triggers"]:
            raise ValidationError("至少需要一个 trigger（触发器）")
        if not isinstance(cfg.get("actions"), list) or not cfg["actions"]:
            raise ValidationError("至少需要一个 action（动作）")
        if "conditions" in cfg and not isinstance(cfg["conditions"], list):
            raise ValidationError("conditions 必须是数组")
        if "mode" in cfg and cfg["mode"] not in ("single", "restart", "queued", "parallel"):
            raise ValidationError("mode 只能是 single、restart、queued 或 parallel")
        return cfg

    async def automations(self) -> list[dict[str, Any]]:
        state_list = await self.states()
        automations = []
        for state in state_list:
            if state["domain"] != "automation":
                continue
            attrs = state.get("attributes") or {}
            config_id = str(attrs.get("id") or state["entity_id"].split(".", 1)[-1])
            item = {
                "id": config_id, "entity_id": state["entity_id"],
                "alias": attrs.get("friendly_name") or config_id,
                "state": state.get("state"), "mode": attrs.get("mode"),
                "last_triggered": attrs.get("last_triggered"),
                "config": None, "config_error": None, "config_available": False,
            }
            try:
                config = await self._request("GET", f"/config/automation/config/{quote(config_id, safe='')}")
                item["config"] = config
                item["config_available"] = True
            except HAApiError as err:
                if err.status == 401 or err.status == 403:
                    raise
                item["config_error"] = err.message
            automations.append(item)
        return sorted(automations, key=lambda a: a["entity_id"])

    async def automation(self, config_id: str) -> dict[str, Any]:
        config_id = str(config_id).strip()
        if not config_id or "/" in config_id or len(config_id) > 200:
            raise ValidationError("无效的自动化 ID")
        config = await self._request("GET", f"/config/automation/config/{quote(config_id, safe='')}")
        return {"id": config_id, "config": config}

    async def reload_automations(self) -> Any:
        return await self._request("POST", "/services/automation/reload", {}, timeout=30)

    async def save_automation(self, config_id: str, config: Any) -> dict[str, Any]:
        config_id = str(config_id).strip()
        if not config_id or "/" in config_id or len(config_id) > 200:
            raise ValidationError("无效的自动化 ID")
        cfg = self._normalize_automation(config)
        await self._request("POST", f"/config/automation/config/{quote(config_id, safe='')}", cfg, timeout=30)
        reload_result = await self.reload_automations()
        return {"ok": True, "id": config_id, "config": cfg, "reload": reload_result or {}}

    async def delete_automation(self, config_id: str) -> dict[str, Any]:
        config_id = str(config_id).strip()
        if not config_id or "/" in config_id or len(config_id) > 200:
            raise ValidationError("无效的自动化 ID")
        result = await self._request("DELETE", f"/config/automation/config/{quote(config_id, safe='')}", timeout=30)
        reload_result = await self.reload_automations()
        return {"ok": True, "id": config_id, "result": result or {}, "reload": reload_result or {}}

    async def render_template(self, template: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        if not isinstance(template, str) or len(template) > 50000:
            raise ValidationError("模板长度必须在 1–50000 字符内")
        data: dict[str, Any] = {"template": template}
        if variables:
            data["variables"] = variables
        try:
            result = await self._request("POST", "/template", data, timeout=15)
        except HAApiError as err:
            if err.status == 404:
                raise HAApiError("模板预览需要 Home Assistant 的模板 API。请确认 Core API 可访问。", err.status)
            raise
        return {"result": result}
