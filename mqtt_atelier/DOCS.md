# MQTT Atelier

面向 Home Assistant 的 MQTT 图形工作台：用可视化表单编写 MQTT Discovery 配置，管理 Broker 上的设备，实时查看消息，并把按钮、传感器和自动化串起来。

> MQTT Atelier 是一个独立的 Home Assistant add-on，不是 HA 自带 MQTT 集成配置页的替代品。它通过标准 MQTT 协议向 Broker 发布 Discovery，由已连接同一 Broker 的 Home Assistant 官方 MQTT 集成消费；自动化则通过 Home Assistant Core API 保存并重载。

![MQTT Atelier 总览](web/qa/13-overview-populated.png)

## 能做什么

- **可视化设备发现**：31 种 MQTT Discovery 组件，包含 `button`、`event`、`sensor` 等。常用字段表单化，支持可用性模板、设备归属、QoS、Retain，也可以切换到 JSON 源码。配置发布到 `homeassistant/<component>/<object_id>/config`。
- **配置生命周期**：创建、查看载荷、编辑、停用/启用、重新发布、删除自身管理的发现配置；同时列出 Broker 上其他客户端发布的外部发现，外部项只读展示。
- **读取现有 YAML（0.1.3+）**：从 `configuration.yaml`、`homeassistant.packages` 和 `!include*` 读取旧式 `mqtt:` 实体与自动化名称，只读预览后可将选中的 MQTT 实体单向导入为停用草稿，再迁移到可视化配置。
- **Broker 设备**：按设备浏览已发现的实体和原始配置；支持重新扫描 retained discovery。
- **消息与发布**：订阅、取消并持久化主题订阅，按主题/载荷筛选和查看保留消息；发布 UTF-8、HEX 或 Base64 载荷，支持 QoS 0–2、Retain、JSON 格式化、本地历史和清除保留消息。
- **可视化自动化**：列出 Home Assistant 自动化，创建、编辑和删除；支持 MQTT、实体状态、Home Assistant 事件、定时、数值阈值触发器，状态/数值/模板条件，灯光切换、`mqtt.publish` 和任意 Home Assistant 服务动作，以及 `single`/`restart`/`queued`/`parallel` 模式。带模板预览和 JSON 高级模式。
- **连接与诊断**：MQTT 3.1.1/5、TCP/TLS、账号密码、自动重连、实时 WebSocket 更新、连接信息和诊断导出。
- **中文响应式界面**：桌面和窄屏均可使用；采用 Tessera 式的中性浅色工作台，左侧紧凑导航、浅灰画布、白色细边框表面、系统字体与功能优先的信息层级，不依赖外部 CDN 或在线字体。

## 在 HAOS 中安装

发布目录是项目里的 [`mqtt_atelier/`](mqtt_atelier/)（自包含应用包，已包含构建后的前端）。

### 从加载项仓库安装（推荐，支持一键升级）

1. 打开 **设置 → 应用 → 安装应用**（旧版为 **设置 → 加载项 → 加载项商店**），点击右上角三点菜单 → **仓库 / Repositories**。
2. 填入仓库地址 `https://github.com/thedongcc/mqtt-atelier`，点击 **添加**，然后关闭对话框。
3. 点击右上角 **检查更新** 并刷新页面。在 **MQTT Atelier Add-ons** 仓库中打开 **MQTT Atelier**，点击 **安装**。首次安装会在你的 HA 主机上构建镜像，需要能访问 GitHub、GitHub Container Registry 和 PyPI，耗时数分钟。
4. 安装后选择 **启动**；需要时启用 **在侧边栏中显示**，再从侧边栏进入 MQTT Atelier。首次连接与原有设置见下文。
5. 以后仓库发布新版本时，HA 会在 **设置 → 应用 → 更新** 或 MQTT Atelier 页面显示更新，点击 **更新** 即可，不需要再复制文件。

> **从旧的本地安装迁移**：本地加载项由 Supervisor 分配 `local_mqtt_atelier` 标识，Git 仓库版使用独立的仓库标识，因此 HAOS 不会把旧的本地安装直接升级成仓库版。这是一次性的来源切换：先在加载项商店添加上述仓库并安装仓库版 0.1.2 或更高版本；启动仓库版前先停止旧本地版，避免两个实例使用同一个 MQTT Client ID 互相挤下线。仓库版的 `/data` 与旧版相互独立；确认新实例的连接和发现正常后，再停用或卸载旧本地版。完成切换后，后续升级都只需要点击 **更新**。

### 本地加载项安装（旧方式，不再推荐）

> **关于“高级模式”**：旧版 Home Assistant 需要在左下角用户资料中开启高级模式；2026 年的新版已逐步移除这个开关，请使用**管理员账户**，找不到开关时无需继续寻找。新版界面把“加载项/Add-ons”改称“应用/Apps”，本地应用目录为 `/local_apps`，旧的 `/addons` 和 Samba 共享中的 `addons` 是兼容别名。

1. 若尚未安装 **Samba share**，打开 **设置 → 应用 → 安装应用 → Samba share**（旧版：设置 → 加载项 → 加载项商店）。在配置页设置一个 SMB 用户名和密码并保存，再在信息页启动。
2. 在 Windows 文件资源管理器地址栏输入 `\\<HA的IP>\local_apps` 并登录。若共享中只有旧名称，进入 `\\<HA的IP>\addons` 也可以。
3. 将构建产物中的 `mqtt_atelier` 文件夹复制到该共享目录。正确结构是 `local_apps/mqtt_atelier/config.yaml`（或旧的 `addons/mqtt_atelier/config.yaml`），不要多套一层 `mqtt_atelier`。
4. 打开 **设置 → 应用 → 安装应用**（旧版：设置 → 加载项 → 加载项商店），点击右上角三点菜单 → **检查更新**，必要时按 `Ctrl+F5` 刷新。**本地应用 / Local apps** 分组会出现 **MQTT Atelier**。
5. 打开它并选择 **安装**。本地应用首次安装会在你的 HA 主机上构建镜像，需要能访问 GitHub Container Registry 和 PyPI，耗时数分钟。安装后选择 **启动**，打开 **在侧边栏中显示**，再从侧边栏进入 MQTT Atelier。

本项目未在真实 HAOS/Docker 环境中构建过；已在 Windows 上对打包后的 Python 服务与真实浏览器做端到端验证，详见“验证”。

### 首次连接

1. 确保 Broker 已运行。使用官方 Mosquitto add-on 时，常见 broker 主机名是 `core-mosquitto`，端口 `1883`；账号密码应是在该 add-on 中配置的 MQTT 用户。也可以连接其他标准 MQTT Broker。
2. 在 **设置** 中填写地址、端口、用户名和密码，点击 **保存并应用连接**。
3. 同一 Broker 上的 Home Assistant **MQTT 集成** 会自动接收新发布的标准发现配置。`event` 也可以由本应用经 MQTT Discovery 发布；它不依赖 HA 配置页中尚未提供的 Event 子条目表单。
4. 在 **发现设备** 中新建配置，或在发现列表里编辑、重新发布。设备上报真实状态后，HA 实体才会获得在线状态和测量值。

在 add-on 内运行时，Home Assistant API 令牌由 Supervisor 的 `SUPERVISOR_TOKEN` 自动提供，不需要手动粘贴。默认发现前缀是 `homeassistant`。

### 读取现有 `mqtt:` YAML（0.1.3+）

进入 **发现设备 → 从 YAML 读取**。加载项通过只读挂载读取 `/homeassistant/configuration.yaml`，也会跟随 `homeassistant.packages`、`!include`、`!include_dir_*`。预览会列出实体名称、类型、主题、设备、配置错误，以及 YAML 自动化名称。Home Assistant 原生 MQTT 子条目或仅存在于其他客户端 retained discovery 的内容不属于 YAML 读取范围。

1. 点击 **从 YAML 读取**。`!secret` 和 `!env_var` 只显示占位符并拒绝导入，不会把密钥或环境变量发到浏览器；使用未知标签或错误字段的实体标为“需检查”，不会默认选中。
2. 选择有效的实体并点击 **导入为停用草稿**。草稿会出现在“我的发现”，但不会发布到 Broker，也不会修改或删除任何 YAML；已存在的同组件、同对象 ID 条目不会重复导入。
3. **若要让应用接管并启用草稿**：先备份 Home Assistant 配置，再手动移除对应的旧 `mqtt:` 实体定义，保留其他配置，并在 Home Assistant 中重载 YAML 或重启。确认原定义已移除后，再回到应用启用草稿；否则同一个 `unique_id` 可能产生重复实体或冲突。启用后由应用发布标准 MQTT Discovery，后续可图形化编辑。
4. YAML 中的 `automation:` 只用于预览，不会自动导入或写回。需要图形化编辑时，请先处理原 YAML 自动化，再在“自动化”页重建。

**当前边界是单向导入，不是双向同步。** 应用不编辑 `configuration.yaml`，也不会把你的 GUI 修改回写到原 YAML；删除一个导入草稿同样不会删除 YAML 定义。这样避免在无备份的情况下自动改写生产配置。

## 本地开发

要求：Python 3.13/3.14、Node.js 20+（已在 Node 24 和 Windows Edge 上测试）。

```powershell
# 前端依赖、构建与同步到 add-on 目录
cd web
npm ci
npm run build
cd ..
C:\Python314\python.exe scripts\sync_addon.py

# 本地启动打包后的服务（默认 http://127.0.0.1:8765）
C:\Python314\python.exe -m atelier
```

本地独立运行时默认没有 Home Assistant 令牌，自动化为只读/不可用，直到在设置中填写 URL 和长期访问令牌，或在环境中提供 `SUPERVISOR_TOKEN`。`ATELIER_HA_URL` 可把本地测试指向一个显式的 Core API 根地址；`ATELIER_HA_CONFIG` 可把 YAML 预览指向本机的 Home Assistant 配置目录（默认 `/homeassistant`）。

不要把独立运行模式直接暴露到不可信网络：它设计为在受 Home Assistant Ingress 认证保护的 add-on 内运行。

## 验证

```powershell
# 39 个 Python 测试：存储、发现规范化、HA API、HTTP/WebSocket、真实 Aedes MQTT Broker 集成、YAML 只读导入、运行时依赖声明
C:\Python314\python.exe -m unittest discover -s tests -v

# 真实浏览器验收：临时 Aedes + 假 HA API + 打包后的 add-on 后端
cd web
node tests/ui_smoke.mjs
```

浏览器验收覆盖：断线初始页、设置连接、读取 YAML 并导入停用草稿、用表单创建 Button/Event/Sensor 发现、用 JSON 源码创建带 `°C`/精度/设备信息的温度传感器、外部 retained 设备只读展示、发布 retained 遥测、实时消息与重新订阅后的 retained 回放、按原 YAML 等价结构用可视化构建器保存两条自动化（MQTT 触发 + `light.toggle`；`state`/`homeassistant start` 触发 + 带 Jinja 模板的 retained `mqtt.publish`），以及 1440px/390px 无横向溢出、无控制台/页面/HTTP 错误。

生成的报告在 [`web/qa/ui-smoke-report.json`](web/qa/ui-smoke-report.json)，截图在 `web/qa/`。UI 验收不触碰真实 HA/Broker，使用临时端口与隔离的临时数据目录。

## 目录

| 路径 | 作用 |
| --- | --- |
| `atelier/` | 规范 Python 源码：aiohttp API/Ingress/WebSocket、Paho MQTT、HA Core API、状态与 catalog |
| `web/` | Vue 3 + Vite 前端、API/WS 封装、发现编辑器与自动化构建器 |
| `static/` | 前端构建产物 |
| `mqtt_atelier/` | 可安装 add-on；由 `scripts/sync_addon.py` 同步源码和静态资源 |
| `tests/` | Python 单元/集成测试、假 HA 服务、真实 Aedes 测试 Broker |
| `web/tests/ui_smoke.mjs` | Edge + playwright-core 端到端验收和截图 |

## 边界

- 应用只直接编辑自己管理的发现记录。通过原生 MQTT 集成子条目或其他客户端发布的外部发现只读展示；YAML 旧式 MQTT 实体只能先只读预览，再手动确认为停用草稿，不会自动成为活动实体。
- 不包含内置 Broker，也不替代 MQTT 集成、HA 的自动化执行引擎或 YAML 文件编辑器。自动化由 Home Assistant 保存、调度和执行，关闭本应用不会停止它们。
- Home Assistant 必须允许通过界面/API 编辑自动化（默认的 UI 模式）；完全禁用界面自动化编辑的 YAML 模式实例仍可浏览，但保存会由 HA 返回错误。
- 自动化构建器覆盖常用触发/条件/动作；不认识的字段在读取时保留，复杂配置可切换 JSON 模式编辑。YAML 自动化仅作只读预览，不自动迁移；YAML 导入也不会回写源文件。
- 真实 HAOS Supervisor/Ingress 与 Docker 镜像构建不在本机验证范围内。
