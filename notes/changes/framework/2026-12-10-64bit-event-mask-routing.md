# 显式事件注册与 64 位整数位掩码路由（v2.1）

- **日期**：2026-12-10
- **范围**：`framework`（关联改动：`cea`）
- **状态**：**已完成**

## 背景与目的

在 `cera` v2.0 中，三条总线统一基于 `ev.type: str` 使用 `fnmatchcase` 进行运行时字符串匹配，存在两个局限：缺少全局事件类型显式声明（拼写错误或死路由规则难以在启动期发现），以及每次管道分发均需重复执行字符串通配匹配。本次升级至 **v2.1**，引入 `cera.add_event` 全局显式注册、64 位 `8 × 8 bit` 大端层级编码与 `(mask, expected, min_mask)` 三元位掩码路由，在保留用户侧可读字符串事件构造体验的同时，实现启动期 Fail-fast 校验与运行期零字符串通配的纯位运算分发。

## 核心改动

1. **全局共享事件命名空间与 `cera.add_event`（`cera/events.py`、`cera/api.py`、`cera/__init__.py`）**：
   - 新增模块加载期 API `cera.add_event(event: str) -> int` 并公开导出（`cera/__init__.py` 共导出六个 `add_*` 函数）。
   - 所有消息类型共享同一个全局命名空间 `EventTable`（位于 `cera/events.py`），不做 `sys` / `in` / `out` 区分，且不允许同模块或跨模块重复注册同名消息类型（重复注册在加载期立即抛 `ValueError`）。
   - 框架初始化时内置预注册 `"system.startup"` 与 `"system.shutdown"`。
   - 强制命名约束：`1 ~ 8` 段以 `.` 分隔的非空标识符段（禁止空段、空白字符与 `*`/`?`/`[`/`]` 通配字符），超出 8 段或单层词汇数超过 `255` 抛 `ValueError`；`add_event` 不生成 `<kind>:<name>@<module>` 资源 ID，直接返回编译后的 64 位无符号整数编码 `int`。

2. **64 位大端层级编码与三元位掩码路由（`cera/events.py`、`cera/pipeline.py`）**：
   - **64 位 `8 段 × 8 bit` 编码**：第 $i$ 段（$0 \le i \le 7$）左移 `shift = 8 * (7 - i)` 位，不足 8 段低位填 `0x00`；`0x00` 保留表示空缺，`0x01 .. 0xFF` 为有效段编码；按段位 Depth `0..7` 独立维护 8 张词表 `level_tables[0..7]`（每层 `1..255` 递增分配，正交复用）。
   - **两级点分通配符与 `(mask, expected, min_mask)` 编译**：仅支持整段 `*`（单段通配）与仅允许出现在末段的 `**`（$\ge 1$ 段子树通配），通过 `min_mask = 0xFF << (8 * (7 - (m - 1)))` 防止短模式误匹配，运行时统一按 `(ev.code & mask) == expected and (ev.code & min_mask) != 0` 匹配。
   - **启动期 Fail-fast 校验**：模块加载完毕编译 `Pipeline` 时，精确模式必须在 `codes` 中存在，通配模式字面量段必须在对应词表存在且掩码至少命中 1 个已注册消息类型，否则启动期抛 `ValueError`（CLI 退出码 `2`）。

3. **事件信封双字段与入队一次查表打包（`cera/types.py`、`cera/engine.py`）**：
   - `BaseEvent` 新增内部整型槽位 `code: int = field(default=0, init=False)`，保留 `ev.type: str` 不变。
   - 用户构造与跨模块发送事件仍直接写字符串；在 `engine.push_sys` / `engine.push_in` / `engine.push_out` 入队边界处由 `Engine` 查自身 `EventTable` 一次性解析填入 `ev.code`（未注册类型当场抛 `ValueError`）。`Pipeline.dispatch` 全程仅使用 `ev.code` 位运算匹配，下游 Handler / `Output` / 日志仍可直接读取 `ev.type`。

4. **Profile 模块与文档同步**：
   - `cea/module/console/__init__.py` 显式注册 `cera.add_event("console.input")` 与 `cera.add_event("console.print")`。
   - 更新架构规范 [`notes/specs/framework/architecture.md`](../../specs/framework/architecture.md) 至 `v2.1`，并同步更新 [`notes/README.md`](../../README.md)。

## 涉及模块

- `cera/events.py`（新增）
- `cera/__init__.py`、`cera/api.py`、`cera/types.py`、`cera/engine.py`、`cera/pipeline.py`、`cera/__main__.py`
- `cea/module/console/__init__.py`
- `tests/test_event_table.py`（新增）、`tests/test_event_routing.py`（新增）及 `tests/` 全套回归用例更新
- `notes/specs/framework/architecture.md`、`notes/README.md`、`notes/changes/framework/2026-12-10-64bit-event-mask-routing.md`

## 验证

```text
.\.venv\Scripts\pytest.exe -v
233 passed
```
