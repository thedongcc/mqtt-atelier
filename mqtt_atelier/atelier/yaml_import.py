"""Read-only preview of legacy MQTT entities defined in Home Assistant YAML.

This is deliberately a one-way, non-destructive import.  The add-on receives
the configuration directory read-only and never edits ``configuration.yaml``.
"""

from __future__ import annotations

import copy
import os
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

from .catalog import SPECS
from .discovery import ValidationError, normalize_config, slugify

MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_FILES = 128
MAX_DEPTH = 12
PLACEHOLDER_PREFIX = "__atelier_unresolved__:"


class YamlImportError(Exception):
    pass


class _Reader:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.files: list[str] = []
        self.warnings: list[str] = []

    def _inside(self, path: Path) -> Path:
        resolved = path.resolve()
        try:
            resolved.relative_to(self.root)
        except ValueError:
            raise YamlImportError("包含路径超出 Home Assistant 配置目录，已拒绝读取") from None
        return resolved

    def load(self, path: Path, depth: int = 0) -> Any:
        if depth > MAX_DEPTH:
            raise YamlImportError("YAML include 嵌套过深")
        if len(self.files) >= MAX_FILES:
            raise YamlImportError("YAML 文件数量超过预览上限")
        path = self._inside(path)
        if not path.is_file():
            raise YamlImportError(f"找不到 YAML 文件：{path.name}")
        if path.stat().st_size > MAX_FILE_BYTES:
            raise YamlImportError(f"{path.name} 超过 2 MB 预览上限")
        relative = path.relative_to(self.root).as_posix()
        self.files.append(relative)
        root, warnings = self.root, self.warnings

        class Loader(yaml.SafeLoader):
            pass

        def included(loader, node):
            name = loader.construct_scalar(node)
            target = loader._atelier_current.parent / os.fspath(name)
            return self.load(target, loader._atelier_depth + 1)

        def included_dir(loader, node, mode):
            name = loader.construct_scalar(node)
            directory = self._inside(loader._atelier_current.parent / os.fspath(name))
            if not directory.is_dir():
                raise YamlImportError(f"找不到 YAML 目录：{name}")
            files = sorted([p for p in directory.iterdir() if p.is_file() and p.suffix.lower() in (".yaml", ".yml")])
            values = [(p.stem, self.load(p, loader._atelier_depth + 1)) for p in files]
            if mode in ("list", "named"):
                return [v for _, v in values] if mode == "list" else {k: v for k, v in values}
            if mode == "merge_named":
                merged: dict[str, Any] = {}
                for _, value in values:
                    if not isinstance(value, dict):
                        raise YamlImportError(f"include 目录 {name} 中的文件应为映射")
                    merged.update(value)
                return merged
            result = []
            for _, value in values:
                if isinstance(value, list):
                    result.extend(value)
                else:
                    raise YamlImportError(f"include 目录 {name} 中的文件应为列表")
            return result

        def secret(loader, node):
            key = loader.construct_scalar(node)
            warnings.append(f"YAML 使用了 !secret {key}；密钥值不会读出或发送到浏览器")
            return PLACEHOLDER_PREFIX + "secret:" + os.fspath(key)

        def env_var(loader, node):
            name = loader.construct_scalar(node).split()[0]
            warnings.append(f"YAML 使用了 !env_var {name}；环境变量值不会读出或发送到浏览器")
            return PLACEHOLDER_PREFIX + "env:" + os.fspath(name)

        for tag, fn in {
            "!include": included,
            "!include_dir_list": lambda l, n: included_dir(l, n, "list"),
            "!include_dir_named": lambda l, n: included_dir(l, n, "named"),
            "!include_dir_merge_list": lambda l, n: included_dir(l, n, "merge_list"),
            "!include_dir_merge_named": lambda l, n: included_dir(l, n, "merge_named"),
            "!secret": secret,
            "!env_var": env_var,
        }.items():
            Loader.add_constructor(tag, fn)
        try:
            with path.open("r", encoding="utf-8-sig") as stream:
                loader = Loader(stream)
                loader._atelier_current = path
                loader._atelier_depth = depth
                try:
                    return loader.get_single_data()
                finally:
                    loader.dispose()
        except (OSError, UnicodeError, yaml.YAMLError, YamlImportError) as err:
            raise YamlImportError(f"读取 {relative} 失败：{err}") from None


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _has_placeholder(value: Any) -> bool:
    if isinstance(value, str):
        return value.startswith(PLACEHOLDER_PREFIX)
    if isinstance(value, dict):
        return any(_has_placeholder(v) for v in value.values())
    if isinstance(value, (list, tuple)):
        return any(_has_placeholder(v) for v in value)
    return False


def _as_entries(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [v for v in value if isinstance(v, dict)]
    return [value] if isinstance(value, dict) else []


def read_ha_yaml(config_dir: str | Path | None = None) -> dict[str, Any]:
    """Return MQTT entities and a compact automation list found in HA YAML."""
    root = Path(config_dir or os.environ.get("ATELIER_HA_CONFIG") or "/homeassistant")
    result: dict[str, Any] = {
        "available": False, "config_dir": str(root), "files": [], "entities": [],
        "automations": [], "warnings": [], "error": "",
    }
    config_file = root / "configuration.yaml"
    if not config_file.is_file():
        result["error"] = "未找到 configuration.yaml。请确认加载项为 0.1.3 或更高版本；如果使用 includes 或 packages，请检查主配置文件。"
        return result
    reader = _Reader(root)
    try:
        document = reader.load(config_file)
    except YamlImportError as err:
        result["error"] = str(err)
        result["warnings"] = list(dict.fromkeys(reader.warnings))
        result["files"] = sorted(set(reader.files))
        return result
    if not isinstance(document, dict):
        result["error"] = "configuration.yaml 顶层不是 YAML 映射，无法解析"
        return result
    result["available"] = True
    documents = [("configuration.yaml", document)]
    home = document.get("homeassistant")
    if isinstance(home, dict) and isinstance(home.get("packages"), dict):
        for name, pkg in home["packages"].items():
            if isinstance(pkg, dict):
                documents.append((f"packages.{name}", pkg))
            elif isinstance(pkg, list):
                documents.extend((f"packages.{name}", p) for p in pkg if isinstance(p, dict))
    seen_ids: dict[tuple[str, str], int] = {}
    for origin, doc in documents:
        mqtt = doc.get("mqtt")
        if not isinstance(mqtt, dict):
            if mqtt is not None:
                result["warnings"].append(f"{origin} 的 mqtt 不是映射，已跳过")
            continue
        for component, raw_value in mqtt.items():
            component = str(component)
            if component not in SPECS:
                if component not in ("broker", "discovery", "discovery_prefix", "birth_message", "will_message"):
                    result["warnings"].append(f"{origin} 的 mqtt.{component} 不是可导入的实体平台，已跳过")
                continue
            for raw in _as_entries(raw_value):
                raw = _json_safe(copy.deepcopy(raw))
                base = slugify(str(raw.get("object_id") or raw.get("unique_id") or raw.get("name") or component), component)
                key = (component, base)
                seen_ids[key] = seen_ids.get(key, 0) + 1
                object_id = base if seen_ids[key] == 1 else f"{base}_{seen_ids[key]}"
                item: dict[str, Any] = {
                    "component": component, "object_id": object_id, "source": origin,
                    "name": str(raw.get("name") or raw.get("unique_id") or object_id),
                    "unique_id": str(raw.get("unique_id") or ""), "config": raw, "error": "",
                }
                try:
                    if _has_placeholder(raw):
                        raise ValidationError("配置包含 !secret 或 !env_var，无法安全导入；请改用字面配置或消息")
                    item["config"] = normalize_config(component, raw)
                except ValidationError as err:
                    item["error"] = str(err)
                result["entities"].append(item)
        for raw in _as_entries(doc.get("automation")):
            config = _json_safe(copy.deepcopy(raw))
            result["automations"].append({
                "id": str(config.get("id") or ""), "alias": str(config.get("alias") or config.get("id") or "未命名自动化"),
                "source": origin, "mode": str(config.get("mode") or "single"),
            })
    result["warnings"] = list(dict.fromkeys(reader.warnings))
    result["files"] = sorted(set(reader.files))
    return result
