# cera v1.0 核心框架与测试套件实现

- **日期**：2026-12-10
- **范围**：`framework`

## 背景与目的

依据 `notes/specs/framework/architecture.md`（v1.0 定稿）落地 `cera` 极简异步 QQ 机器人框架工程配置、核心运行时与完整的 `pytest` 自动化测试套件，覆盖加载期注册、Profile 动态导入、三总线串并行管道调度及确定性启停生命周期。

## 核心改动

- **`pyproject.toml` & `.gitignore`**：定义 `cera` 包构建配置（Python >= 3.13，运行时仅依赖 `PyYAML`，开发依赖 `pytest` / `pytest-asyncio`）与仓库忽略规则。
- **`cera/types.py` & `cera/__init__.py` & `cera/py.typed`**：定义 `Bus`（`0: SYS` / `1: IN` / `2: OUT`）、`Stage`（`0..4`）枚举、`SysMessage` / `InMessage`（含 `reply()` 参数拷贝防别名污染与 `stop_propagation()`）/ `OutMessage` 信封模型、五类注册项元数据结构体及顶层公共 API 导出。
- **`cera/api.py`**：实现 `bind_load_context` 加载期注册上下文与 `add_input` / `add_output` / `add_handler` / `add_startup` / `add_shutdown`；强制 `async def` 校验、`<kind>:<callback_name>@<module>` 资源标识生成与同注册表冲突检测、`bus` / `stage` / `event` 参数校验。
- **`cera/loader.py`**：实现 `bot.yaml` 解析与结构校验、`module/` 合法模块扫描（拒绝路径穿越、`_` 前缀与带点非法包名）、`enabled_modules` / `disabled_modules` 集中启停控制；通过每次加载独立合成命名空间（`_cera_loaded_<uid>.module.<name>`）与源码直编加载器支持包内相对导入、多实例隔离及异常时完整清理 `sys.modules`。
- **`cera/pipeline.py`**：实现默认 `stage 0..4` 分组与显式 `pipeline.<bus>` 一维/二维串并行编排（未知/跨总线/重复 ID 快速失败、未编排 Handler 告警并排除）；同阶段 `asyncio.gather` 并行、跨阶段串行、`fnmatchcase` 匹配、`stop_propagation()` 阻断及逐回调异常隔离。
- **`cera/bot.py`**：实现 `Bot` 三总线消费循环（每条事件独立异步 Task）、`startup` 顺序执行、`input` 常驻任务、`system.startup` / `system.shutdown` 系统事件、出站 `bus=2` Handler 改写/拦截与 `Output` 广播/定向路由、停机多轮在途排空、逆序（LIFO）`shutdown` 钩子及同一实例顺序重跑状态重置。
- **`cera/__main__.py`**：实现 `python -m cera <profile_path>` CLI 入口，区分 Profile 加载配置/模块错误（退出码 `2`）、运行时错误（退出码 `1`）与 `KeyboardInterrupt`（退出码 `130`）。
- **`tests/`**：新增 `conftest.py`、`test_api_and_loader.py`、`test_pipeline.py`、`test_bot_lifecycle.py`、`test_cli.py`，共 111 项自动化测试覆盖核心流程与边界场景。

## 验证

```text
.\.venv\Scripts\pytest.exe -v
111 passed
```
