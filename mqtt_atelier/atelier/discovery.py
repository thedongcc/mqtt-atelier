"""MQTT discovery topic helpers, canonicalization, and validation."""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from typing import Any

from .catalog import REQUIRED, SPECS

SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_]*$")
TOPIC_RE = re.compile(r"^[^\s#+]+$")
LIST_FIELDS = {"event_types", "options", "modes", "fan_modes", "swing_modes", "preset_modes",
               "effect_list", "available_tones", "fan_speed_list", "supported_features", "modes"}
BOOL_FIELDS = {"enabled_by_default", "retain", "optimistic", "force_update",
               "code_arm_required", "code_disarm_required", "optimistic", "reports_position",
               "color_temp_kelvin", "support_volume_set"}
NUMBER_FIELDS = {"min", "max", "step", "min_temp", "max_temp", "temp_step", "min_humidity",
                 "max_humidity", "brightness_scale", "speed_range_min", "speed_range_max",
                 "suggested_display_precision", "expire_after", "off_delay",
                 "position_open", "position_closed", "min_kelvin", "max_kelvin"}


class ValidationError(ValueError):
    pass


def slugify(value: str, fallback: str = "entity") -> str:
    value = (value or "").strip().lower()
    # MQTT discovery object IDs are ASCII. Transliterate accents, then keep the same
    # lowercase input alphabet the editor and API validator accept.
    value = unicodedata.normalize("NFKD", value)
    value = value.encode("ascii", "ignore").decode("ascii")
    value = re.sub(r"[^a-z0-9]+", "_", value).strip("_")
    if not value:
        return fallback
    if value[0].isdigit():
        value = f"{fallback}_{value}"
    return value


def clean_topic(value: Any, *, pattern_ok: bool = False) -> str:
    if not isinstance(value, str):
        raise ValidationError("主题必须是字符串")
    value = value.strip()
    if not value:
        raise ValidationError("主题不能为空")
    if any(c.isspace() for c in value):
        raise ValidationError("主题不能包含空白字符")
    if not pattern_ok and ("#" in value or "+" in value):
        raise ValidationError("主题不能包含通配符 # 或 +")
    return value


def valid_subscription(pattern: Any) -> str:
    if not isinstance(pattern, str) or not pattern.strip():
        raise ValidationError("订阅主题不能为空")
    p = pattern.strip()
    if any(c.isspace() for c in p):
        raise ValidationError("订阅主题不能包含空白字符")
    parts = p.split("/")
    for i, part in enumerate(parts):
        if "#" in part and (part != "#" or i != len(parts) - 1):
            raise ValidationError("# 只能单独作为最后一个层级")
        if "+" in part and part != "+":
            raise ValidationError("+ 必须独占一个主题层级")
    return p


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def config_hash(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def discovery_topic(prefix: str, component: str, object_id: str, node_id: str | None = None) -> str:
    if node_id:
        return f"{prefix}/{component}/{node_id}/{object_id}/config"
    return f"{prefix}/{component}/{object_id}/config"


def parse_discovery_topic(topic: str, prefix: str) -> dict[str, str | None] | None:
    prefix = prefix.rstrip("/")
    if not topic.startswith(prefix + "/") or not topic.endswith("/config"):
        return None
    parts = topic[len(prefix) + 1:].split("/")
    if len(parts) == 3:
        component, object_id, tail = parts
        if tail != "config":
            return None
        return {"component": component, "object_id": object_id, "node_id": None}
    if len(parts) == 4:
        component, node_id, object_id, tail = parts
        if tail != "config":
            return None
        return {"component": component, "object_id": object_id, "node_id": node_id}
    return None


def normalize_config(component: str, raw: dict[str, Any]) -> dict[str, Any]:
    """Normalize form-friendly values and validate basics without dropping keys."""
    if not isinstance(raw, dict):
        raise ValidationError("配置必须是 JSON 对象")
    if component not in SPECS:
        raise ValidationError(f"不支持的 MQTT 平台: {component}")
    cfg = dict(raw)
    # Undo dotted keys sent by clients that don't build nested device objects.
    for key in list(cfg.keys()):
        if key.startswith("device.") and isinstance(key, str):
            sub = key.split(".", 1)[1]
            val = cfg.pop(key)
            if isinstance(cfg.get("device"), dict):
                cfg["device"].setdefault(sub, val)
            else:
                cfg["device"] = {sub: val}
    device = cfg.get("device")
    if isinstance(device, dict):
        device = {k: v for k, v in device.items() if v not in (None, "", [], {})}
        ids = device.get("identifiers")
        if isinstance(ids, str):
            ids = [x.strip() for x in ids.split(",") if x.strip()]
        if isinstance(ids, list):
            ids = [str(x).strip() for x in ids if str(x).strip()]
        if ids:
            device["identifiers"] = ids
        else:
            device.pop("identifiers", None)
        if device:
            cfg["device"] = device
        else:
            cfg.pop("device", None)
    # Convert comma-separated lists for list fields.
    for key in LIST_FIELDS:
        if key in cfg:
            val = cfg[key]
            if isinstance(val, str):
                val = [x.strip() for x in val.split(",") if x.strip()]
            elif isinstance(val, list):
                val = [str(x) for x in val if str(x).strip()]
            if val:
                cfg[key] = val
            else:
                cfg.pop(key)
    for key in BOOL_FIELDS:
        if key in cfg:
            val = cfg[key]
            if isinstance(val, str):
                low = val.strip().lower()
                if low in ("true", "1", "yes", "on"):
                    val = True
                elif low in ("false", "0", "no", "off"):
                    val = False
                else:
                    raise ValidationError(f"{key} 必须是布尔值")
            if val is None:
                cfg.pop(key)
            else:
                cfg[key] = bool(val)
    for key in NUMBER_FIELDS:
        if key in cfg and cfg[key] not in (None, ""):
            try:
                cfg[key] = int(cfg[key]) if key in ("min", "max", "step", "speed_range_min", "speed_range_max",
                                                   "off_delay", "suggested_display_precision") and float(cfg[key]).is_integer() else float(cfg[key])
            except (TypeError, ValueError):
                raise ValidationError(f"{key} 必须是数字")
        elif key in cfg:
            cfg.pop(key)
    for key in ("qos",):
        if key in cfg and cfg[key] not in (None, ""):
            try:
                cfg[key] = int(cfg[key])
            except (TypeError, ValueError):
                raise ValidationError("QoS 必须是 0、1 或 2")
            if cfg[key] not in (0, 1, 2):
                raise ValidationError("QoS 必须是 0、1 或 2")
        else:
            cfg.pop(key, None)
    # Drop blanks, but keep explicit false and zero.
    for key in list(cfg):
        if cfg[key] is None or cfg[key] == "" or cfg[key] == [] or cfg[key] == {}:
            if key not in ("payload", "payload_on", "payload_off", "payload_press"):
                cfg.pop(key)
    # Use the standard aliases accepted by MQTT discovery.
    if cfg.get("unit_of_measurement") is None and cfg.get("unit_of_measurement") != "":
        pass
    for key in REQUIRED.get(component, []):
        if key not in cfg:
            raise ValidationError(f"{component} 缺少必填字段: {key}")
    for key in ("command_topic", "state_topic", "availability_topic", "topic", "image_topic",
                "url_topic", "mode_command_topic", "mode_state_topic", "brightness_command_topic",
                "brightness_state_topic", "rgb_command_topic", "rgb_state_topic",
                "color_temp_command_topic", "color_temp_state_topic", "effect_command_topic",
                "effect_state_topic", "position_topic", "set_position_topic", "json_attributes_topic",
                "current_temperature_topic", "temperature_command_topic", "temperature_state_topic",
                "target_humidity_command_topic", "target_humidity_state_topic", "latest_version_topic",
                "installed_version_topic", "send_command_topic", "set_fan_speed_topic"):
        if key in cfg:
            cfg[key] = clean_topic(cfg[key])
    if component == "event":
        if not cfg.get("event_types"):
            raise ValidationError("event 缺少 event_types")
    if component == "select" and not cfg.get("options"):
        raise ValidationError("select 缺少 options")
    if component == "image" and not (cfg.get("image_topic") or cfg.get("url_topic")):
        raise ValidationError("image 需要 image_topic 或 url_topic")
    if component == "device_automation":
        if cfg.get("automation_type") != "trigger":
            raise ValidationError("device_automation 的 automation_type 应为 trigger")
    return cfg


def validate_slug(value: str, label: str = "object_id") -> str:
    if not isinstance(value, str) or not SLUG_RE.match(value):
        raise ValidationError(f"{label} 只能包含小写字母、数字和下划线，且不能以数字开头")
    return value


def preview(record: dict[str, Any], prefix: str) -> dict[str, Any]:
    topic = discovery_topic(prefix, record["component"], record["object_id"], record.get("node_id"))
    return {"topic": topic, "payload": record["config"], "config": record["config"]}
