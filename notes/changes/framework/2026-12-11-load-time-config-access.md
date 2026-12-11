# 加载期配置读取机制（`cera.module_config` / `cera.profile_config`）

- **日期**：2026-12-11
- **范围**：`framework`
- **状态**：**已完成**
- **关联变更**：[console 模块移除 output 并支持配置 verbose 动态注册 Handler](../../cea/2026-12-11-console-verbose-handlers.md)

---

## 1. 背景与问题

在 `cera` 当前实现中，`Engine.run()` 的启动顺序为（见 [engine.py](../../../cera/engine.py#L112-L136)）：

1. 调用 `load_profile_config(self.profile_dir)` 解析 `<profile>/cera.yaml` 得到完整 `config` 字典；
2. 调用 `load_profile_modules(self.profile_dir, config)` 动态导入各启用的 `<profile>/module/<name>/__init__.py`；
3. 调用 `self._build_pipelines(registry, config=config)` 编译事件位掩码与阶段管道；
4. 原子提交 `self.config`、`self.registry` 与管道，然后运行 `startup` 钩子。

然而在步骤 2 中，`load_profile_modules` 仅在内部读取了 `config.get("engine")` 用于过滤启用模块，随后进入 `bind_load_context(registry, module_name)`（见 [loader.py](../../../cera/loader.py#L198) 与 [api.py](../../../cera/api.py#L48-L70)），并未将已解析的 `config` 注入加载上下文，也没有暴露任何加载期配置读取 API。

这导致模块在 `__init__.py` 注册阶段无法根据 `cera.yaml` 动态执行注册逻辑——例如：
- 根据配置中的事件类型列表或开关动态调用 `cera.add_handler(...)`（如 `console` 模块的 `verbose` / `verbose_events` 监听）；
- 根据配置开关决定是否注册特定 `input` / `output` / `provider` / `host`；
- 根据配置参数设置注册期静态属性（如 `cera.add_host(..., maxsize=...)`）。

---

## 2. 已确认设计原则

1. **保持加载期与运行期的严格边界**：
   - 加载期仍**不向模块暴露 `Engine` 实例**，确保模块导入阶段无法调用 `push_*`、`require`、`connect`、`stop()` 等运行期操作，避免初始化顺序竞争；
   - 按最小必要接口原则，本次仅暴露配置读取函数，不暴露 `profile_dir()`。
2. **仅限加载上下文内有效**：
   - 与 `cera.add_*` 一致，加载期配置读取函数必须在 `bind_load_context` 激活期内调用；在加载期之外（含运行期回调或普通导入）调用统一抛出 `RuntimeError`（运行期应继续使用 `engine.module_config(...)` 与 `engine.config`）。
3. **防御性深拷贝（防止跨模块配置污染）**：
   - `config` 在 `load_profile_modules` 完成后还会用于 `_build_pipelines` 与赋值给 `Engine.config`。
   - 加载期读取函数每次返回 `copy.deepcopy(...)`，确保模块在 `__init__.py` 中即使对返回字典做了 `pop`、`setdefault` 或就地修改，也不会影响后续模块、管道编译或 `Engine.config`。
4. **向后兼容现有调用方**：
   - `bind_load_context(registry, module_name, config=None)` 新增的 `config` 参数保持可选且默认为 `None`（视为空字典 `{}`），不破坏现有大量仅传 2 个参数的测试代码。

---

## 3. 核心设计

### 3.1 加载上下文与加载器扩展

1. **`cera/api.py`（`_LoadContext` 与 `bind_load_context`）**：
   - `_LoadContext` 新增字段 `config: dict[str, Any] = field(default_factory=dict)`。
   - `bind_load_context` 签名更新为：
     ```python
     @contextmanager
     def bind_load_context(
         registry: ModuleRegistry,
         module_name: str,
         config: dict[str, Any] | None = None,
     ) -> Iterator[None]: ...
     ```
   - 当 `config is not None` 且非 `dict` 时抛出 `ValueError("profile config must be a mapping")`。
2. **`cera/loader.py`（`load_profile_modules`）**：
   - 将第 198 行 `with bind_load_context(registry, module_name):` 更新为：
     ```python
     with bind_load_context(registry, module_name, config=config):
     ```

### 3.2 新增公开 API（`cera/api.py` & `cera/__init__.py`）

新增两个加载期配置读取函数，并在 `cera/__init__.py` 的 `__all__` 中导出（公开导出符号由 18 个扩充至 20 个）：

1. **`cera.module_config(module: str | None = None) -> dict[str, Any]`**
   - 调用 `_require_context()` 校验当前处于模块加载上下文内，否则抛出 `RuntimeError`。
   - 解析目标模块名：
     - 当 `module is None`（默认推荐）：使用当前正在加载的 `context.module_name`；
     - 当显式传入 `module` 时：校验其为 `str`（否则抛 `TypeError`）且去空白后非空（否则抛 `ValueError`）。
   - 从 `context.config.get("modules")` 读取对应模块节：若 `modules` 为 `dict` 且 `modules.get(target)` 为 `dict`，返回 `copy.deepcopy(section)`；否则返回 `{}`（语义与 `Engine.module_config` 完全对齐）。

2. **`cera.profile_config() -> dict[str, Any]`**
   - 调用 `_require_context()` 校验当前处于模块加载上下文内，否则抛出 `RuntimeError`。
   - 返回 `copy.deepcopy(context.config)`（完整 `cera.yaml` 解析映射，供少数需读取全局节的场景使用）。

### 3.3 使用示例

```python
# <profile>/module/console/__init__.py
import cera

# 读取当前模块自己的静态配置节（即 cera.yaml -> modules.console）
_cfg = cera.module_config()

# 或显式读取指定模块节 / 完整配置
_other_cfg = cera.module_config("other_module")
_full_cfg = cera.profile_config()
```

---

## 4. 影响范围与验证规划

- **框架源码修改**：`cera/api.py`、`cera/loader.py`、`cera/__init__.py`。
- **规范同步**：已同步更新 [notes/specs/framework/architecture.md](../../specs/framework/architecture.md)（3.1 与 3.4 节加载期 API 清单，以及 3.5.1 节更新 `console` 内置示例）与 [notes/README.md](../../README.md)。
- **测试覆盖与验证**（`tests/test_api_and_loader.py`、`tests/test_events.py`）：
  1. 在 `bind_load_context` 外及运行期回调（`startup`）内调用 `cera.module_config()` / `cera.profile_config()` 抛出 `RuntimeError`；
  2. 模块 `__init__.py` 内不传参 `cera.module_config()` 自动命中自身模块名，`cera.module_config("other")` 命中指定模块；
  3. 嵌套 `bind_load_context` 正确保存与恢复外层配置；
  4. 缺失 `modules` 或目标模块配置时安全返回 `{}`；
  5. 返回值为深拷贝，模块加载期原地修改返回值不影响其他模块及最终 `engine.config` / `engine.module_config(...)`；
  6. 非法 `module` 参数（非字符串、空字符串/纯空白）分别抛出 `TypeError` / `ValueError`，20 个公开导出符号验证通过。

---

## 5. 验证结果

```text
.\.venv\Scripts\pytest.exe -v
467 passed in 4.48s
```
