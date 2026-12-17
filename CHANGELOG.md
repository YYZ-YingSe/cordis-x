# Changelog / 变更记录

This file records user-visible changes. Development work is listed under Unreleased until a release is made.

本文件记录对使用者可见的变化。尚未发布的开发内容列在 Unreleased 下，不视为已发布版本。

## Unreleased

### Runtime and SDKs / 运行时与 SDK

- Admission still checks the entire schema. Identity-only bindings retain a declaration index. Dynamic consumers share a reflection pool on first use.
  准入时仍检查完整模式。仅核对类型身份的绑定保留声明索引。动态消费者首次使用时建立共享反射池。

- Package creation and verification release each member's private anonymous buffer after use. Hashing, native inspection and staging still consume the same bytes.
  代码包创建和核验逐项释放私有匿名内存，摘要、原生依赖分析和暂存仍使用同一份内容。

- Independently decoded method and codec signatures reuse successful root checks for the same immutable source and root name. Standalone reflection remains scoped to its own files.
  分别解码的方法签名和编解码器签名可以复用相同不可变来源和根名已经通过的根消息检查。独立反射仍限定在自身文件范围内。

- Interface preparation shares reflection indexes across compatible descriptor sets. Portable identity, root membership and extension visibility stay scoped to the original source. Native reflection pools can include other declarations from the same interface.
  同一接口内兼容的描述集共享反射索引。可移植合同身份、根消息与扩展可见性仍由原始来源决定。原生反射池可包含同一接口的其他声明。

- Typed middleware accepts a per-call default result via `run_with_default` in Rust and C++ or `runWithDefault` in TypeScript. Contract-mode terminals skip decoding unused inputs. Handlers and binding policies stay in effect.
  Rust 和 C++ 的 `run_with_default`、TypeScript 的 `runWithDefault` 支持为单次中间件调用指定固定结果。contract 模式下链末尾省去未使用的输入解码，处理方和绑定校验策略仍然生效。

- Runtime and Loader expose `subscribe_instances()` for observers that can ignore effect-only completions. Loader subscriptions include configuration changes. Full subscriptions still report effect completions.
  Runtime 和 Loader 的 `subscribe_instances()` 可用于观察实例变化，单独的副作用清理完成不会触发通知。Loader 同时报告配置变化。完整订阅仍报告副作用清理完成。
- Update the Session host and process SDKs together. A `middleware_terminal` callback with zero business messages uses the input retained by that run. One message replaces it, even when the replacement is empty. The terminal keeps its invocation context and cleanup lifetime.
  Session 宿主和进程 SDK 需要一起更新。`middleware_terminal` 回调携带零条业务消息时使用本次调用保存的输入，携带一条时使用替换正文，包括零字节正文。终端的调用上下文和清理责任保持不变。

- Interface exports can reuse a host-confirmed definition within one plugin activation. Each object still has its own reference, caller context and cleanup. The export protocol changed across Process, HTTP, ABI and Wasm. Update the host and SDKs together and regenerate bindings. Rust `Descriptor::digest()` now borrows the cached string.
  同一次插件激活中，导出对象可复用宿主已确认的接口定义。每个对象仍独立登记、按实际调用方执行并单独释放。Process、HTTP、ABI 和 Wasm 的导出协议同时变更，需一起更新宿主与 SDK 并重新生成绑定。Rust 的 `Descriptor::digest()` 现在返回缓存摘要的借用。

- Hosts can explicitly cap concurrent work in Process, ABI and Wasm. With default settings, live tasks and callbacks share growable registries. Session peers must use the same negotiated operation layout.
  Process、ABI 和 Wasm 的并发额度由宿主显式设置。默认按实际工作量登记任务与回调，Session 两端使用同一套协商后的槽位布局。

- Dependency-driven activation, scoped effects, caller-owned resources, events, middleware, and managed tasks.
  按依赖激活插件，提供作用域副作用、调用者所有的资源、事件、中间件和受管理任务。
- Native Rust, C ABI, process, and WebAssembly execution paths, with Rust, C++, and TypeScript SDKs for their supported backends.
  提供原生 Rust、C ABI、进程和 WebAssembly 执行路径，以及对应的 Rust、C++、TypeScript SDK。
- Provider replacement and Broker routing that retain in-flight work and the implementation behind existing resources.
  提供方替换与 Broker 路由保留在途工作和已有资源所依赖的实现。
- Declarative loading, artifact preparation, and configuration updates through application-registered sources.
  通过应用注册的来源进行声明式加载、制品准备和配置更新。

### Contracts and builds / 契约与构建

- Protobuf-based generation of messages, clients, server interfaces, resource operations, and control operations for Rust, C++, and TypeScript.
  从 Protobuf 定义生成 Rust、C++、TypeScript 消息、客户端、服务端接口、资源操作和控制操作。
- Separate handwritten resources and generated code, with concrete paths owned by framework, example, and test build configuration.
  手写资源与生成代码分离，具体路径由框架、示例和测试的构建配置管理。
- Source workspace integration and developer-managed external toolchains.
  通过源码工作区接入，外部工具链由开发者管理。
- Optional setup scripts for Rust, Python, TypeScript, Protobuf, native C++, and Wasm, with an explicit installation prefix; CI uses the same scripts to prepare its dependencies.
  提供 Rust、Python、TypeScript、Protobuf、原生 C++ 和 Wasm 的可选搭建脚本，安装目录由使用者指定；CI 使用同一套脚本准备依赖。

### Project / 项目

- English and Chinese project introductions and contribution guides, issue forms, and a pull request template.
  提供中英文项目介绍、贡献指南、Issue 表单和 Pull Request 模板。
