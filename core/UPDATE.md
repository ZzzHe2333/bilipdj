# 更新日志

---

## v3.0.26（2026-12-30）

- 修复了一些问题。
- 更新版本标识与维护记录。

---

## v3.0.25-test（测试版，2026 年）

- 基于 v3.0.24 的抖音礼物处理修复测试版；修复零钻礼物识别、价格未知礼物处理，以及部分礼物连击重复结算或误合并问题。
- 详细变更与验证范围参见 [测试版发行说明](./RELEASE_NOTES.md)。此版本为预发布版，不替代 v3.0.24 正式版。

---

## v3.0.24（正式版）

- Windows 后端启动就绪与本机 HTTP 接口检查。
- Windows Tk / Web 抖音扫码登录与直播间参数获取、抖音礼物监听及统一队列支持。
- 礼物帧处理限制、浏览器配置隔离和登录敏感信息保护。
- 上述内容依据 [v3.0.25-test 发行说明](./RELEASE_NOTES.md) 的“继承自 v3.0.24”章节整理。

---

## v3.0.23（2026-10-10）

### 公益下载加速
- Windows Tk 和 Web Portable 更新线路新增 github.akams.cn、ghfile.geekertao.top、github.dpik.top、gh.dpik.top；原 GitHub 官方与 gh-proxy.com 继续保留。
- GitHub API 仍官方直连，仅改写公开 Release 资源下载 URL，第三方需每次明确确认；失败回退官方并继续执行 SHA-256 / Range 校验。
- 第三方服务可能限流或暂时不可用，不保存长期第三方信任。

---

## v3.0.0（2026-09-11）

### 插件化与 DanmuEvent
- 完成 `.bilipdj-plugin` 插件管理器、Python / JavaScript 双运行时、权限和完整性校验。
- 新增 `config_schema` 动态插件设置，以及受控 `host.httpRequest()`。
- QueueManager 改为平台无关 `DanmuEvent` 标准输入，第三方平台不再依赖伪造 Bilibili JSON。

### 发布前稳定性与安全
- Python / JavaScript 插件私有数据增加 4 MiB 单文件、64 MiB 总容量、1024 文件数量限制。
- 修复更新检查在 Release manifest 不可用时可能被旧 `now/update-manifest.json` 降级的问题。
- Windows Tk / Web Portable 打包新增 frozen EXE QuickJS 插件端到端自检。
- 普通 `now` push / PR 的 Release job 保持 skipped，只有显式发布流程可以创建 Release。

### 兼容
- 旧 Bilibili `DANMU_MSG` 和插件 `processDanmu/process_danmu_json` 接口继续保留。
- 新插件推荐使用 `process_danmu_event/processDanmuEvent`。

---

## v1.0.8（2026-07-18）

### 程序内自动更新
- “关于”页新增最新版本检查、完整更新说明、下载进度和“下载并安装”按钮。
- Windows 打包版启动后在后台自动检查一次 GitHub Latest Release，不阻塞主界面。
- 版本号按数字分段比较，正确处理 `1.0.10` 与 `1.0.9` 等版本。

### 下载与安全校验
- 精确下载当前版本对应的 Windows ZIP 和 `.sha256` 附件。
- 下载先写入 `.part` 临时文件，并校验附件大小，避免使用不完整文件。
- 安装前计算本地 SHA-256，与 Release 摘要完全一致后才允许继续。
- 更新包解压前检查路径穿越，拒绝包含不安全路径的 ZIP。

### 独立更新器与回滚
- 新增 `updater.exe`，复制到临时目录运行，等待 `main.exe` 完全退出后替换程序目录。
- 自动保留主配置、权限、功能开关、样式、`core/cd` 队列数据和日志。
- 更新前创建完整备份；替换失败或新版启动后提前退出时，自动恢复旧版本并重启。
- 更新过程写入程序目录旁的更新日志，成功后保留一份上一版本备份。

### 打包与测试
- Windows 发布包现在包含 `main.exe`、`paiduijitm.exe` 和 `updater.exe`。
- GitHub Release 和 Actions Artifact 同时发布 ZIP 与 SHA-256 文件。
- 新增 5 项自动更新测试；连同原有测试共 15 项全部通过。
- Windows Server 2022 原生 PyInstaller 构建和三个 EXE 产物检查通过。

### 首次升级说明
- v1.0.7 及更早版本没有内置更新器，因此升级到 v1.0.8 仍需手动下载 ZIP。
- 安装 v1.0.8 后，后续版本可直接在程序“关于”页中自动升级。

---

## v1.0.7（2026-07-18）

### 启动体验与响应性
- 点击“启动服务”后立即显示动态按钮文字、阶段提示和不确定进度条，避免用户误以为程序没有响应。
- 启动动作延迟到 Tkinter 完成首次界面重绘后执行，窗口在保存配置和创建后端进程期间仍能正常刷新。
- 启动期间禁用重复启动和停止操作，并显示等待光标；成功、失败或取消后统一恢复界面状态。

### 启动速度优化
- 启动前保存配置时不再访问尚未运行的后端接口，功能开关改为直接写入本地配置。
- 队列存档切换延后到后端健康检查通过后执行，移除启动前无意义的连接失败与超时等待。
- 正常运行期间手动保存配置仍保留后端即时生效逻辑，不影响原有使用方式。

### 状态可信度与错误处理
- 创建后端进程后，在后台线程轮询本地接口，只有服务真正响应才显示“后端已启动”。
- 后端提前退出时报告退出码；等待超过约 15 秒时报告超时和最后一次连接错误。
- 启动失败会清理残留进程、恢复按钮和进度条，并同时写入日志和弹出明确错误提示。

### 测试与发布
- 新增 5 项启动流程回归测试，覆盖动画、界面重绘、后台就绪检测、本地配置保存和 Python 语法解析。
- 连同原有服务器监听配置测试共 10 项，发布前全部通过。
- Windows x64 Release 改为使用 `RELEASE_NOTES.md` 作为详细发布正文，并将说明文件一并打入 ZIP。

---

## v0.4.1（2026-04-14）

### 新功能
- 设置页平台参数区添加可滚动 Canvas，抖音大量参数不再拥挤
- 抖音参数支持从直播间链接一键获取（URL query 中 room_id 优先于 HTML 解析结果）
- 新增用户教学文档 GUIDE.md（快速开始 / 界面导览 / B站/抖音接入 / 排队指令 / 常见问题）

### 修复
- **抖音弹幕"没有弹幕"根本原因修复**：
  - `room_status` 正则增加 7 条兜底模式，覆盖不同页面结构
  - 仅在明确 `offline`（status=4）时停止轮询，`unknown` 状态乐观继续连接
  - `_load_runtime_cfg` 读取 `live_info` 预置字段（`room_id` / `ttwid` 等）作为 HTML 解析失败时的兜底
  - `preset` 字段覆盖逻辑修复：`"0"` 也视为空值，不再阻止预置值生效
- **`QueueArchiveManager` 竞态修复**：`_read_state` / `_write_state` / `get_active_slot` / `set_active_slot` 加 `threading.Lock` 保护，避免多线程并发读写状态 JSON 文件
- **GUI 刷新线程积压修复**：队列 Tab 和黑名单 Tab 的定时刷新增加忙碌标志，避免前一次请求未完成时新线程叠加

### 文档
- `ai.md`、`README.md` 全量重写，同步当前所有功能

---

## 2026-04-11（二次修订）UTC+08:00

### UI 科技感重设计（直角控件 + 霓虹主题）

**core/ui/moren.css**
- 队列文字颜色改为青色霓虹 `#00e5ff`，使用 `text-shadow` 替代仅有的 webkit-text-stroke 实现发光效果
- `.pdj-confirm-pending` 动画由简单透明度脉冲改为青/白霓虹色切换闪烁
- `.vText span` 同步应用霓虹发光

**core/ui/config.html**
- `body` 背景：深黑 `#07101e` + `repeating-linear-gradient` 扫描线纹理 + 径向渐变
- `.panel`：移除 `border-radius`，改为左侧 3px 青色实线边框、顶角/底角 CSS `::before/::after` L 形装饰、`box-shadow` 顶部发光
- `h3` 标题：等宽字体、大写、青色霓虹 `text-shadow`、`[ ]` 前后装饰符
- `input` / `textarea`：直角（`border-radius: 0`）、暗色底、底边高亮；focus 时全框发光
- `button`：直角、深背景 + 青色边框 + 大写字母 + 字间距；hover 时 `box-shadow` 扩散发光；disabled 时降低不透明度
- `label`：小写转大写、青灰色、等宽字体
- `.tip`：添加 `//` 代码注释风前缀

**core/ui/cookie_login.html**
- 与 config.html 同步科技感处理
- `.card`：直角、左侧 3px 青色实线、L 形角装饰、顶部发光
- `#qrcode`：保持白色背景（供手机扫码），外框改为青色发光直角边框
- `.status`：等宽字体、青色霓虹色、`>` 命令行风格前缀
- `.hint`：`//` 注释风前缀
- `button`：与 config.html 一致的直角霓虹按钮风格

**ai.md / README.md / UPDATE.md**
- 根据当前代码架构完整重写，补充抖音平台、10 槽存档、全部 API 端点、UI 样式说明等

---

## 2026-04-11 UTC+08:00

**bilipdj_onedir.spec**
- 主面板打包产物名调整为 `main.exe`，输出路径变更为 `dist\bilipdj\main.exe`

**package-windows-local.ps1**
- 新增本地 Windows 打包脚本，统一处理依赖安装、PyInstaller 构建、透明窗口程序集成与 `core/cd` 清理

**.github/workflows/package-windows-x64.yml**
- GitHub Action 改为直接调用本地打包脚本，发布 zip 内主程序保留为 `main.exe`，不再额外重命名

## 2026-04-09 UTC+08:00

### 透明弹窗 OBS 兼容 + GUI 操控 + 打包修复 + 配置页简化

**core/overlay_host.py**
- 移除右键关闭（`<Button-3>`）和双击切换置顶（`<Double-Button-1>`）的快捷绑定，改由主 GUI 统一管控
- Windows 下不再使用 `overrideredirect(True)`，改为保留普通 HWND 并通过 Win32 API 移除 `WS_CAPTION | WS_SYSMENU | WS_MINIMIZEBOX | WS_MAXIMIZEBOX | WS_THICKFRAME`，使窗口在 OBS 「窗口捕获」按标题 "排队透明弹窗" 可正常被发现和捕获
- 启动时立即调用 `withdraw()` 隐藏窗口，Win32 样式调整完成后再 `deiconify()`，避免装饰帧闪烁
- 新增 CLI 参数 `--no-topmost`，供主控制台在重启时传入置顶状态

**core/control_panel.py**
- 透明窗口设置区新增控制按钮行：**关闭弹窗 / 置顶 / 取消置顶**
- 新增 `_set_overlay_topmost(topmost)` 方法：更新置顶状态，若弹窗正在运行则自动重启并传入 `--no-topmost` 标志
- `_build_overlay_command()` 在 `self._overlay_topmost == False` 时追加 `--no-topmost` 参数
- 设置页 Cookie 字段右侧新增 **获取** 按钮，点击调用 `open_config()` 直接打开浏览器配置页
- 提示文案更新为 OBS 窗口捕获操作引导

**core/ui/config.html**
- 去除「权限用户」和「扫码回调」两个 section，配置页仅保留 UID、Cookie 字段及扫码获取入口
- 标题改为「弹幕排队姬 - 登录」
- 移除 `readLocalCookie`、`formatUserList`、`parseUserList` 等无关方法
- `saveConfig` 保持回传 `roomid` 和 `callback`（不展示但防止覆盖已有配置）

**bilipdj_onedir.spec**
- 修复高危 bug：`name` 字段恢复为 ASCII `"bilipdj"`，解决 CI 路径失配（`dist\bilipdj\bilipdj.exe`）和非 ASCII 产物名乱码问题

**paiduijitm.spec**
- 从 onedir（含 COLLECT，产物为目录）改为 **onefile**（直接打进 EXE），产物为单文件 `dist\paiduijitm.exe`，与主程序同级放置时可被 `APP_DIR / "paiduijitm.exe"` 直接找到

**.github/workflows/package-windows-x64.yml**
- 新增 `pyinstaller --noconfirm --clean paiduijitm.spec` 构建步骤
- 构建完成后将 `dist\paiduijitm.exe` 复制至 `dist\bilipdj\`，随主包一同发布，确保线上包透明弹窗功能完整

---

## 2026-04-08 （二次修订）UTC+08:00

### 性能优化、打包修复、体验改善

**core/control_panel.py**
- 修复：后端未启动时拖动窗口卡顿问题——`_auto_refresh_queue` / `refresh_runtime_status` 增加 `_backend_is_running()` 守卫，后端未运行时不发送任何 HTTP 请求
- 修复：切换日志级别为 INFO 时 DEBUG 日志仍显示的 bug——新增 `_LEVEL_ORDER` 字典和 `_LOG_LEVEL_RE` 正则，在 `_enqueue_log` 中过滤低级别日志
- 修复：打包后 GUI 日志栏中文乱码——日志 `Text` 控件改用 `font=("Microsoft YaHei UI", 9)`（Windows 专用系统中文字体）
- 修复：启动 GUI 窗口时有隐藏窗口闪烁——`main()` 改为先 `withdraw()` + `wm_attributes("-alpha", 0)` 隐藏，布局完成后再 `deiconify()` + `alpha=1` 显示，避免打断输入法
- 修复：启动子进程（后端）时出现命令行窗口闪烁——`subprocess.Popen` 增加 `creationflags=CREATE_NO_WINDOW`（Windows）
- 新增：`性能` 标签页，显示 CPU 使用率、本进程内存（RSS）、系统内存占用、磁盘占用、GPU 占用（nvidia-smi / GPUtil 双路回退）
- 新增：顶部按钮栏增加 `配置页` 按钮，打开 `/config` 页面
- 修改：`open_config` / `open_web` 不再弹出对话框，改为在日志栏输出红字免费提醒 + 侵权法律后果说明
- 修改：`关于` 标签页补充著作权侵权法律条款（民事赔偿 + 刑事追责，著作权法第五十三条，最高三年有期徒刑）
- 修改：默认直播间号改为 `3049445`

**core/server.py**
- 将 `/api/runtime-status`、`/api/queue/state`、`/api/queue/switch`、`/api/queue/log`、`/favicon.ico`、`/.well-known/...` 的访问日志降至 DEBUG 级别，减少 INFO 日志噪声
- 修复：切换存档槽位后重启丢失选择的 bug——`save_config` 将 `slots`（固定=5）与 `active_slot`（用户选择 1~5）分开写入，`run_server` 先创建 `QueueArchiveManager(slots=5)` 再调用 `set_active_slot(cfg_active_slot)`，彻底解耦
- `ensure_runtime_layout()`：首次启动自动生成 `quanxian.yaml` / `kaiguan.yaml` / 5 个存档 CSV（若缺失）
- 默认超级管理员改为 `一纸轻予梦`
- YAML 配置路径统一：打包 exe 时使用 `APP_DIR`（exe 同级目录），开发模式使用 `CORE_DIR`（`core/` 目录）

**bilipdj_onedir.spec**
- `hiddenimports` 新增 `qrcode.*`（main/constants/util/image.base/image.pil/image.pure）、`PIL.*`（Image/PngImagePlugin）、`brotli`、`psutil`——修复打包后扫码获取 Cookie 功能失效的问题

**配置文件迁移**
- `config.yaml` / `quanxian.yaml` / `kaiguan.yaml` 从项目根目录移入 `core/` 目录，与 `control_panel.py` 同级

**.github/workflows/package-windows-x64.yml**
- "Debug Python env" 步骤从 `shell: cmd` 改为 `shell: pwsh`，`findstr` 改为 `Select-String`，修复 findstr 无匹配返回 exit code 1 导致 CI 失败的问题
- "Install build dependencies"：`pip uninstall` 失败时使用 `2>$null; Write-Host` 替代 `||`，兼容 PowerShell 语义
- "Create release zip"：打包路径改为 `core\quanxian.yaml` / `core\kaiguan.yaml`（适配迁移后路径）
- `pip install` 新增 `psutil`

---

## 2026-04-08 UTC+08:00

### 修复存档槽位切换 + 权限系统 + 功能开关

**core/backend/server.py**
- `QueueArchiveManager`：新增 `get_active_slot()` / `set_active_slot(slot)` 方法，以 `active_slot` 字段替代原有 `next_slot` 轮转写入，确保存档始终写入用户选择的槽位
- `QueueArchiveManager.write_snapshot()`：不再轮转，改为写入当前 `active_slot`
- `QueueManager.restore_from_archive()`：启动时从 `active_slot` 恢复，而非按时间戳取最新（**修复**重启后存档不生效的 bug）
- `QueueManager.switch_to_slot()`：切换前先调用 `set_active_slot()` 持久化槽位选择
- 新增常量 `QUANXIAN_PATH` / `KAIGUAN_PATH`
- 新增 `DEFAULT_QUANXIAN` / `DEFAULT_KAIGUAN` 默认值字典
- 新增 `load_quanxian()` / `save_quanxian()` / `load_kaiguan()` / `save_kaiguan()` 函数
- `QueueManager`：新增 `_super_admins` / `_kaiguan` 字段，新增 `load_quanxian()` / `load_kaiguan()` / `_has_super_admin()` 方法
- `QueueManager._has_op_permission()`：super_admin 拥有最高权限
- `QueueManager._process()`：`添加管理员` / `取消管理员` 命令改为仅 super_admin 可用；各排队命令增加 kaiguan 开关判断；舰长插队改为受 kaiguan `jianzhang_chadui` 控制
- 新增 `GET /api/quanxian` / `POST /api/quanxian` 接口
- 新增 `GET /api/kaiguan` / `POST /api/kaiguan` 接口
- `run_server()`：启动时加载并注入 quanxian 和 kaiguan 配置

**core/gui/control_panel.py**
- 新增 `权限` 标签页（`_build_quanxian_tab()`）：4 个 Text 区域分别对应 super_admin / admin / jianzhang / member，每行一个用户名，支持在线保存/刷新；后端未运行时写本地文件
- 新增 `开关` 标签页（`_build_kaiguan_tab()`）：9 个 Checkbutton 对应各排队命令开关，支持在线保存/刷新；后端未运行时写本地文件

**quanxian.yaml**（新建）
- 权限配置默认文件，包含 super_admin / admin / jianzhang / member 四个级别

**kaiguan.yaml**（新建）
- 功能开关默认文件，控制各排队命令是否启用

---

## 2026-04-08 09:40 UTC+08:00

### Debug 弹幕日志 + 存档槽位切换联动

**core/backend/server.py**
- `_log_business_message`：DEBUG 日志由元数据摘要改为输出原始 `uname` + `msg` 内容
- `QueueManager.process_danmu_json`：在处理前新增 DEBUG 日志，记录原始弹幕用户名和消息
- `QueueArchiveManager.read_snapshot_by_slot(slot)`：新增公开方法，按指定槽位号读取存档
- `QueueManager.switch_to_slot(slot)`：新增方法，从指定槽位加载队列到内存并广播 `QUEUE_UPDATE`
- 新增 `POST /api/queue/switch` 接口（`{"slot": N}`），供 GUI 触发存档切换

**core/gui/control_panel.py**
- `save_to_file()` 保存成功后自动调用 `_switch_queue_slot()`
- 新增 `_switch_queue_slot()`：向 `/api/queue/switch` 发请求，切换后端内存队列并刷新前端显示；后端未运行时静默提示

---

## 2026-04-08 09:07 UTC+08:00

### 排队逻辑后端化 + GUI 多标签页改版

**core/backend/server.py**
- 新增 `QueueManager` 类，将排队业务逻辑完整迁移至 Python 后端
- 维护线程安全的纯文本队列 `_persons`，支持从 CSV 存档恢复并自动剥离旧 HTML 格式
- `DANMU_MSG` 弹幕不再直接广播，改为路由进 `QueueManager` 处理队列命令
- 队列变化时自动广播 `{"type": "QUEUE_UPDATE", "queue": [...]}` 并写入 CSV 存档
- 新 WebSocket 客户端连接后立即推送当前队列快照
- `POST /api/config` 保存后同步刷新 `QueueManager` 的管理员/黑名单配置
- 新增 `GET /api/queue/state` 接口，返回当前内存队列（供调试使用）
- 新增 `import re` 模块级导入

**core/ui/myjs.js**
- 大幅精简（1334 行 → 120 行），移除全部排队业务逻辑
- 仅保留 WebSocket 连接、接收 `QUEUE_UPDATE` 渲染队列、接收 `PDJ_STATUS` 状态事件
- 从 `/api/config` 加载 `roomid` / `uid` 用于状态显示

**core/gui/control_panel.py**
- GUI 改为 `ttk.Notebook` 多标签页布局
  - **日志**：直播间连接状态指示 + 实时后端日志
  - **设置**：所有配置字段及保存/刷新按钮
  - **关于**：版本号、工具说明、免费软件声明
- 启动/停止后端和打开 Web 界面按钮固定在顶部，切换标签始终可见
