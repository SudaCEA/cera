# 按模块划分 `data/` 持久化目录 API（`cera.module_data_dir` / `Engine.module_data_dir`）

- **日期**：2026-12-11
- **范围**：`framework`
- **状态**：**已完成**

---

## 1. 背景与目标

`Engine` 当前已在初始化时声明 `self.data_dir = self.profile_dir / "data"`，并在 `Engine.run()` 启动阶段确保 `<profile>/data/` 根目录存在（见 [engine.py](../../../cera/engine.py#L37) 与 [engine.py](../../../cera/engine.py#L114)），但框架尚未提供按模块划分子目录的标准 API，且模块在加载/注册阶段无法获取 `data_dir`。

为了避免各模块自行拼接 `engine.data_dir / "<module>"`、重复处理 `mkdir` 与路径安全校验，并允许模块在顶层注册期一次性保存私有目录常量供运行期复用，本次按**方案 A（保持运行期无隐式 `ContextVar`、加载期与运行期各自提供对称入口）**新增按模块划分的持久化目录 API：

- **加载期（注册期）**：`cera.module_data_dir(module: str | None = None, *, create: bool = True) -> Path`
- **运行期**：`engine.module_data_dir(module: str, *, create: bool = True) -> Path`

---

## 2. 已确认设计原则

1. **保持加载期与运行期的严格边界（方案 A）**：
   - 不引入运行期隐式 `ContextVar`，继续恪守 [architecture.md](../../specs/framework/architecture.md#L340-L341) 中“运行期显式传参、无隐式全局状态”的架构约束；
   - 模块若希望在运行期免去重复传入模块名，可在模块顶层加载期保存常量：`DATA_DIR = cera.module_data_dir()`，运行期直接使用该 `Path` 常量（或在需要访问其他模块目录 / 动态按需获取时调用 `engine.module_data_dir("<module>")`）。
2. **默认自动创建子目录**：
   - `create: bool = True` 为默认行为，调用即确保 `<profile>/data/<module>` 目录存在（`mkdir(parents=True, exist_ok=True)`）；
   - 传入 `create=False` 时仅解析并校验路径，不触碰文件系统（便于只读探测或避免产生空目录）。
3. **仅限加载上下文有效的 `cera.module_data_dir`**：
   - 与 `cera.add_*`、`cera.module_config`、`cera.profile_config` 保持一致，在 `bind_load_context` 外（含运行期回调）调用一律抛出 `RuntimeError`；
   - 若手动调用 `bind_load_context` 时未提供 `data_dir`，调用 `cera.module_data_dir()` 明确抛出 `RuntimeError`，不静默回退到当前工作目录。
4. **严格的模块名与路径安全校验**：
   - 复用与 `cera.loader` 一致的合法模块名约束并防止路径穿越、驱动器注入与符号链接逃逸，保证结果严格位于 `<profile>/data/<module>`。
5. **向后兼容 `bind_load_context`**：
   - 新增关键字参数 `data_dir: str | Path | None = None`，默认 `None`，不破坏现有 2 参数 / 3 参数调用方与测试。

---

## 3. 核心设计

### 3.1 加载上下文与加载器扩展

1. **`cera/api.py`（`_LoadContext` 与 `bind_load_context`）**：
   - `_LoadContext` 新增字段 `data_dir: Path | None = None`。
   - `bind_load_context` 签名扩展为：
     ```python
     @contextmanager
     def bind_load_context(
         registry: ModuleRegistry,
         module_name: str,
         config: dict[str, Any] | None = None,
         *,
         data_dir: str | Path | None = None,
     ) -> Iterator[None]: ...
     ```
   - `data_dir` 参数校验（在切换 `_active_context` 之前执行，确保失败时不残留激活上下文）：
     - `None`：保留为 `None`；
     - `str`：若包含 `\x00` 或去空白后为空，抛出 `ValueError`，否则转为 `Path(data_dir).resolve()`；
     - `Path`：若包含 `\x00` 抛出 `ValueError`，否则转为 `data_dir.resolve()`；
     - 其他类型（含 `bool`/`int` 等）：抛出 `TypeError`。
   - 将 `_require_context()` 错误文案微调为 `"cera.add_* and load-time helpers may only be called while a profile module is being loaded (inside a bind_load_context block)"`（保留 `"load-time"` 关键词，兼容既有断言）。

2. **`cera/loader.py`（`load_profile_modules`）**：
   - 计算 `data_dir = profile_dir.resolve() / "data"`（与 `Engine.__init__` 中的 `self.profile_dir.resolve() / "data"` 保持完全一致）；
   - 在 [cera/loader.py](../../../cera/loader.py#L199-L201) 中调用：
     ```python
     with bind_load_context(registry, module_name, config=config, data_dir=data_dir):
     ```
   - `load_profile_modules` 本身不主动创建目录；仅在 `Engine.run()` 创建根 `data/` 或模块调用 `module_data_dir(..., create=True)` 时按需创建。

### 3.2 共享路径解析与安全校验（`cera/api.py`）

新增内部共享辅助函数 `resolve_module_data_dir(data_dir: Path, module: str, *, create: bool = True) -> Path`（供 `cera.module_data_dir` 与 `Engine.module_data_dir` 共用）：

1. **类型校验**：
   - `module` 非 `str` $\rightarrow$ 抛出 `TypeError`；
   - `create` 非严格 `bool`（`not isinstance(create, bool)`）$\rightarrow$ 抛出 `TypeError`。
2. **模块名与路径穿越校验**：
   - 若 `not module`、`module != module.strip()`、`module.startswith("_")`、命中 Windows 保留设备名（`CON`/`PRN`/`AUX`/`NUL`/`COM1..9`/`LPT1..9` 及 `os.path.isreserved`），或包含 `/`、`\`、`.`、`:`、`\x00` 任一非法字符 $\rightarrow$ 抛出 `ValueError`；
   - 令 `base = data_dir.resolve()`、`target = (base / module).resolve()`；
   - 纵深校验 `target.parent != base` $\rightarrow$ 抛出 `ValueError`（防止符号链接或平台特殊路径逃逸出 `data/`）。
3. **目录创建**：
   - 若 `create is True`：执行 `target.mkdir(parents=True, exist_ok=True)`（若同名普通文件已存在，自然抛出 `FileExistsError`）；
   - 若 `create is False`：直接返回 `target`，不做磁盘写入。

### 3.3 新增公开 API

1. **加载期：`cera.module_data_dir`（`cera/api.py` & `cera/__init__.py`）**
   ```python
   def module_data_dir(
       module: str | None = None,
       *,
       create: bool = True,
   ) -> Path: ...
   ```
   - 先调用 `_require_context()`（加载期外抛出 `RuntimeError`）；
   - 若 `context.data_dir is None`，抛出 `RuntimeError("data_dir is not available in the current load context")`；
   - `target_module = context.module_name if module is None else module`；
   - 返回 `resolve_module_data_dir(context.data_dir, target_module, create=create)`。
   - 同步加入 `cera/__init__.py` 的 `__all__`（公开导出符号由 20 个增至 21 个）。

2. **运行期：`Engine.module_data_dir`（`cera/engine.py`）**
   ```python
   def module_data_dir(
       self,
       module: str,
       *,
       create: bool = True,
   ) -> Path:
       return resolve_module_data_dir(self.data_dir, module, create=create)
   ```
   - `module` 为必填 `str`，与 `Engine.module_config(module: str)` 风格一致；
   - 复用 `resolve_module_data_dir`，与加载期拥有完全一致的校验与创建语义。

### 3.4 模块使用示例

```python
# <profile>/module/memory/__init__.py
import cera

# 推荐：在加载期一次性获取并创建当前模块私有数据目录（<profile>/data/memory）
DATA_DIR = cera.module_data_dir()
DB_PATH = DATA_DIR / "state.sqlite3"


async def on_message(engine: cera.Engine, ev: cera.InEvent) -> None:
    # 运行期直接使用顶层常量 DATA_DIR，或按需显式读取指定模块目录
    other_dir = engine.module_data_dir("other_module", create=False)
    ...
```

---

## 4. 影响范围与验证规划

- **框架源码修改**：
  - `cera/api.py`：扩展 `_LoadContext` / `bind_load_context`，新增 `resolve_module_data_dir` 与 `module_data_dir`；
  - `cera/loader.py`：`load_profile_modules` 向 `bind_load_context` 传入 `data_dir=profile_dir.resolve() / "data"`；
  - `cera/engine.py`：`Engine` 新增 `module_data_dir(self, module: str, *, create: bool = True) -> Path`；
  - `cera/__init__.py`：导出 `module_data_dir`（`__all__` 更新为 21 个符号）。
- **规范与文档同步**：
  - `notes/specs/framework/architecture.md`：更新 3.1 节（21 个导出符号）、3.2 节（`data/<module>/` 约定）、3.4 节（`cera.module_data_dir` 规范）与 3.9 节（`Engine.module_data_dir`）；
  - `notes/README.md`：按需补充 `framework` 范围说明。
- **测试覆盖与验证**（`tests/test_api_and_loader.py`、`tests/test_events.py`、`tests/test_engine_lifecycle.py`）：
  1. `cera.module_data_dir()` 在加载上下文外与运行期回调（`startup`/`input`/`handler`/`output`）中抛出 `RuntimeError`；
  2. `bind_load_context` 未传 `data_dir` 时调用 `cera.module_data_dir()` 抛出 `RuntimeError`，但仍向后兼容 `add_*` 与 `module_config`；
  3. 嵌套 `bind_load_context` 正确保存与恢复外层 `data_dir`；非法 `data_dir` 类型、空字符串或含 `\x00` 路径报错且不残留/不破坏外层激活上下文；
  4. `cera.module_data_dir()` 默认指向 `<profile>/data/<current_module>` 并自动创建目录；`create=False` 时不创建目录；支持显式 `module="other"` 与相对 `data_dir`；
  5. `engine.module_data_dir("demo")` 默认创建并返回 `<profile>/data/demo`；`create=False` 不创建目录；同名普通文件冲突时 `create=True` 抛 `FileExistsError`、`create=False` 不触碰磁盘；
  6. 非法 `module` 参数（非 `str` 含 `None`/`bool` 抛 `TypeError`；空串、含首尾空白、`_private`、`.`、`..`、`a/b`、`a\b`、`a.b`、`C:foo`、`\x00`、Windows 保留设备名抛 `ValueError`）、符号链接逃逸与非 `bool` 的 `create`（如 `1`/`0`/`"yes"` 抛 `TypeError`）全部被拒绝；
  7. 真实 Profile 加载与 `Engine.run()` 端到端测试：模块顶层保存 `DATA_DIR = cera.module_data_dir()` 并在运行期读写文件，与 `engine.module_data_dir("<module>")` 返回完全一致的 `Path`；
  8. 公开导出 `__all__` 数量与符号校验（21 个）。
