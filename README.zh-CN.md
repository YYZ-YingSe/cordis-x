# Cordis-X

[English](README.md) · 简体中文

Cordis-X 是用 Rust 编写的可嵌入插件运行时，负责服务依赖、异步任务、资源管理和代码替换，支持原生 Rust、C ABI 动态库、WebAssembly 组件及独立进程。

应用通过 Cordis-X 向插件提供服务，并管理插件的生命周期。插件开发者使用 Rust、C++ 或 TypeScript SDK 实现服务；使用者则通过应用安装和管理插件。插件从哪里获取、可以访问哪些能力，由应用决定。

项目仍处于开发阶段，API、协议和生成代码会随设计一同调整。目前通过源码工作区接入，Rust crate 和 npm 包尚未配置为公开发布。

纯观察与实际操作分开：计时器、取消通知、join、ready 和状态查询可以退出等待，原任务、初始化和贡献不受影响。Rust 所有适配器必须显式实现 `Backend::observe(Observation)` 与 `submit(Operation)`，没有默认空实现或旧接口回退。Native 直接观察运行时状态；ABI 在基础 Context 提供 observe/cancel_observation 并保留原完成回调；Process 使用原请求身份撤销观察、不另占操作槽；Wasm 撤销标准导入并归还请求槽。C++ 各渠道共同迁移，TypeScript 用 AbortSignal 显式退出观察且只缓存已交付终态。真实 RPC、资源获取、释放及失败责任继续排空。宿主与 guest SDK 必须一起重建。

针对性验证：`cargo test -p cordis-wasm --test waits --locked` 自动构建当前 Native/ABI/Process/Wasm 探针，还会运行 C++ Wasm 取消探针，要求开发环境已有 Rust Wasm target、链接器和 C++ WASI 工具；`cargo test -p cordis-sdk-runtime --test resources --locked` 验证资源所有权、迟到获取、在途排空与一次释放。

## 插件的生命周期

一个插件可能注册监听器、启动后台任务、创建资源，还可能调用其他插件。替换它的代码时，这些工作都需要有明确的去向。

Cordis-X 在运行时跟踪这些关系：

- **依赖决定激活顺序。** 消费方声明需要的服务，在合适的提供方就绪后激活。
- **副作用带有清理操作。** 插件为需要撤销的工作登记逆操作，在所属作用域中按逆序清理。
- **资源归调用者所有。** 资源可以在创建它的调用结束后继续使用，由持有方控制释放；已经进入的调用排空后，资源才会关闭。
- **取消等待不丢弃责任。** 丢弃一个等待中的 Future，不代表远端工作已经停止，也不代表资源已经释放。
- **代码替换保留已有工作的归属。** 普通提供方替换会协调依赖它的插件。Broker 则可以将新调用切换到新实现，让已有资源继续使用原来的实现。

清理失败和无法确认的远端结果会保留在运行时状态中。无法确认释放已经完成时，运行时不会将其报告为成功。

## 一个原生示例

原生 Rust API 中的服务直接携带 Rust 值，调用不需要消息编码或生成绑定。

```rust
use cordis_sdk::{Plugin, Result, Runtime, Service};
use std::sync::Arc;

fn greeting() -> Service<String> {
    Service::new("example.greeting", "1")
}

#[tokio::main]
async fn main() -> Result<()> {
    let runtime = Runtime::new();

    let provider = runtime.install(
        Plugin::new("greeting", |ctx| async move {
            ctx.defer("greeting cleanup", |_| async {
                println!("greeting: stopped");
                Ok(())
            })?;
            ctx.provide(&greeting(), Arc::new("Hello from Cordis-X".to_owned()))
        })
        .provides(&greeting()),
    )?;

    let consumer = runtime.install(
        Plugin::new("reader", |ctx| async move {
            let message = ctx.dependency(&greeting())?
                .with(|value, _| Ok(value.clone()))?;
            println!("{message}");
            Ok(())
        })
        .requires(&greeting()),
    )?;

    consumer.ready().await?;
    provider.restart().await?;
    consumer.ready().await?;
    runtime.shutdown().await
}
```

重启提供方时，消费方会退出原来的激活，再绑定新的提供方。关闭运行时会清理剩余的激活实例。

准备 Rust 1.96 或更新版本，并将 `protoc` 加入 `PATH` 后，可以在仓库根目录运行现有示例，观察这一过程：

```sh
cargo run --locked -p cordis-sdk --example lifecycle
```

[生命周期示例](sdk/rust/native/examples/lifecycle.rs)展示了消费方清理时，其依赖的数据库连接仍然可用。[Broker 示例](sdk/rust/native/examples/broker.rs)展示了新请求切换到新实现后，已有事务继续使用旧实现：

```sh
cargo run --locked -p cordis-sdk --example broker
```

## 统一宿主绑定

`cordis-host` 通过真实 Runtime 连接 portable 服务。选定提供方后统一使用
`Dependency::new(&service)?`，提供方可以是 native Rust、Process、C ABI 或 managed
Wasm。消费方接收同一份 `HostBindings`，其中包含依赖、事件、中间件、授权工厂和
发布值；命令、WASI imports、容量等执行选项仍由各自适配器负责。

```rust,ignore
use cordis_host::{Dependency, HostBindings};

// `provider` is a declared Service<T> with its interface descriptor.
let bindings = HostBindings {
    dependencies: vec![Dependency::new(&provider)?],
    ..Default::default()
};
let mut process = cordis_remote::ProcessSpec::new(executable);
process.bindings = bindings;
```

资源能力继续保留原 Runtime owner 和清理结果。本地原生消息保留类型对象；编码和私有
句柄映射由执行边界负责。自定义提供端实现共同 `Provider` 合同，新增适配器无需为其余
每个后端分别写桥。宿主自有 `Service<T>` 可通过 `Dependency::messages`、`bytes` 或
`json` 显式接入。[真实后端矩阵](crates/cordis-wasm/tests/unified_host.rs)覆盖异构资源、
控制通道和子插件工厂。

## 执行后端

宿主运行时使用 Rust。仓库提供以下插件 SDK 路径：

| 后端 | 仓库支持的插件语言 | 执行边界 |
| --- | --- | --- |
| Native | Rust | 宿主进程内的类型化服务 |
| C ABI | Rust、C++ | 加载到宿主进程的动态库 |
| WebAssembly | Rust、C++ | 由 Wasmtime 托管的 Component Model 实例 |
| Process | Rust、C++、Node.js 上的 TypeScript | 通过带帧边界的标准输入输出或 HTTP 通信的子进程 |

可移植 SDK 提供服务、资源、依赖调用、事件、中间件、子插件、作用域、任务和清理副作用。不同后端的能力仍然明确区分：基础 Wasm world 导出服务和资源，managed world 还可以导入宿主 Context 操作。

类型化中间件的末尾需要使用最终输入时，调用 `run(ctx, args, terminal)`。
如果末尾只返回固定结果，Rust 使用 `run_with_default(&ctx, args, decision)`，
C++ 使用 `run_with_default(ctx, args, decision)`，TypeScript 使用
`runWithDefault(ctx, args, decision)`。SDK 在派发前保存本次结果快照，
仅在到达链末尾时返回。处理方仍可改写输入、提前返回、拒绝或修改返回结果。
contract 模式省去末尾未使用的输入解码，checked 和 audit 仍核验替换后的输入。

业务 DTO 不设隐式字符串/bytes 总额或集合节点配额，保留字段声明、深度和循环引用检查。Native、C ABI 和组件 Payload 不继承 Process 限额。Process/HTTP 由宿主的 `ProcessSpec.frame_capacity` 指定容量（部署默认 1 MiB），初始化时统一传给 Rust/C++/TypeScript；物理读入先检查容量再分配，在途操作、连接和输出槽位保持有界且持有到操作结算。内存分配、protobuf 表示、控制元数据与 Wasm Store 限制仍生效。应用传完整类型值，不编写传输分块协议。

Process 和 managed Wasm 的普通调用默认没有执行期限。宿主可显式设置 `execution_timeout`；初始化、实际取消后的排空与清理使用独立期限。丢弃等待不等于取消操作。

Process 普通接纳容量直接遵循宿主的 `max_inflight`，不再受固定 128 槽布局限制；清理和反向调用保留独立容量。HTTP I/O 阶段在 Rust、C++、TypeScript 中统一使用 `ProcessSpec.io_timeout`（默认 5 秒），不将已接纳业务的等待算作 I/O 超时。Wasm 调用容量同样遵循宿主配置和实际运行时表示上限，不另设 1,024/4,096 次调用的封顶。

原生插件和 C ABI 动态库拥有宿主进程的权限。独立进程本身不构成插件沙箱。Wasm 能访问什么，取决于宿主授予的导入和 WASI 能力，以及配置的执行限制。

WASI TCP 连接和监听分别通过 `Wasi::tcp_connect`、`Wasi::tcp_bind` 配置，
都支持 `TcpAccess::Addresses(vec![socket_address])` 地址列表和
`TcpAccess::Unrestricted` 不限制模式。框架默认是空列表，禁止对应操作；
应用可将自己的产品默认设为不限制。TCP 不限制仍受操作系统约束，不会开启
DNS 或 UDP，目录权限也继续单独配置。

C++ 进程适配器要求 POSIX 环境；C++ Wasm 构建需要对应的 WASI 目标库，可由可选的环境搭建脚本编译。仓库包含 Linux、macOS 和 Windows 的 CI 配置，但配置文件本身不代表所有后端与平台组合都已完成验证。

## 快捷搭建环境

可选的[环境搭建脚本](tools/setup/setup.py)提供 Rust、Python、Node.js 与 npm 工具、`protoc`、原生 C++ 依赖和 C++ Wasm 工具链的安装入口。工具存放目录由使用者指定，不影响应用的插件目录或代码生成目录。

macOS 或 Ubuntu/Debian 上，按需安装系统前提后执行：

```sh
bash tools/setup/system.sh
python3 tools/setup/setup.py --prefix "$HOME/.local/share/cordis-tools"
source "$HOME/.local/share/cordis-tools/env.sh"
```

搭建脚本需要 Python 3.12+。macOS 上若安装的 Python 不在 `PATH` 中，`system.sh` 会输出对应命令。Windows 使用 PowerShell：

```powershell
./tools/setup/system.ps1
# 系统安装结束后重新打开终端。
py -3.12 tools/setup/setup.py --prefix "$env:LOCALAPPDATA/CordisTools"
. "$env:LOCALAPPDATA/CordisTools/env.ps1"
```

只需要部分工具时，可传入 `--only rust protoc`，或调用对应脚本，例如 `python3 tools/setup/cpp.py --prefix /path/to/tools`。安装仅在显式调用时发生，构建和生成命令不会安装工具。支持范围、版本及前提见[贡献指南](CONTRIBUTING.zh-CN.md#开发环境)。

## 契约与生成代码

跨语言服务使用 Protobuf 消息，并通过 Cordis 声明描述服务身份、依赖、资源操作、控制操作和业务错误。编译器在标准消息类型之外，生成类型化客户端、服务端接口、分派代码和描述数据。

例如，加法服务可以同时声明两个必填操作数，以及溢出时返回的业务错误：

```proto
syntax = "proto3";
package example;

import "cordis/options.proto";
import "cordis/types.proto";

message AddArgs {
  optional sint64 left = 1 [(cordis.schema.required) = true];
  optional sint64 right = 2 [(cordis.schema.required) = true];
}

service Adder {
  option (cordis.schema.contract) = {
    name: "example.adder"
    revision: "1"
    config: "cordis.data.Unit"
  };
  rpc Add(AddArgs) returns (cordis.data.Int64) {
    option (cordis.schema.errors) = "overflow";
  }
}
```

业务代码实现加法，生成代码处理分派和已声明的消息契约。同一服务已有 [Rust](sdk/rust/examples/portable/src/adder.rs)、[C++](sdk/cpp/examples/adder.cpp) 和 [TypeScript](sdk/typescript/examples/adder.ts) 实现。

生成需要 `protoc`，TypeScript 还需要 `protoc-gen-es`。准备工具并安装仓库的 npm 依赖后，项目的构建脚本可以调用：

```sh
npm ci --ignore-scripts
npm run codegen -- generate \
  --input /path/to/plugin/api.proto \
  --proto-path /path/to/plugin \
  --out /path/to/plugin/generated \
  --languages rust,cpp,typescript
```

输入、输出和模块引用由使用方的构建配置决定。应用不需要采用 Cordis-X 仓库的目录结构。

## 接入应用

应用按需选择 SDK 和执行后端。Rust 使用工作区或路径依赖，C++ 使用 CMake `add_subdirectory`，TypeScript 通过 npm workspace 或应用自己的构建流程接入 SDK 源码。

应用注册插件来源，并授予依赖和能力。Loader 可以应用声明式配置、准备插件制品，再通过运行时协调变更。应用界面、插件发现与分发、存储位置和信任策略仍由应用开发者决定。

| 示例 | 展示的行为 |
| --- | --- |
| [原生生命周期](sdk/rust/native/examples/lifecycle.rs) | 依赖激活、重启与清理顺序 |
| [分步骤副作用](sdk/rust/native/examples/stepwise.rs) | 为异步初始化中已完成的步骤保留清理操作 |
| [Broker](sdk/rust/native/examples/broker.rs) | 切换新请求，同时保留旧资源 |
| [Loader](sdk/rust/native/examples/loader.rs) | 由应用注册插件来源并处理配置变更 |
| [可移植资源](sdk/rust/examples/portable/src/resources.rs) | 多种执行适配器共用资源业务逻辑 |
| [工作流](sdk/typescript/examples/workflows.ts) | 生成的事件、中间件、子插件工厂和值发布接口 |

## 仓库结构

| 路径 | 内容 |
| --- | --- |
| `crates/` | 运行时、Loader、执行宿主、契约与编译器 |
| `sdk/` | Rust、C++、TypeScript 插件 API 及示例 |
| `protocols/` | 共用的 ABI 头文件、WIT 接口与 Protobuf 定义 |
| `examples/` | 共用的示例契约、资源和构建配置 |
| `tests/` | 共用的测试契约、夹具和构建配置 |
| `tools/codegen/` | 仓库生成入口和工具版本声明 |
| `tools/setup/` | 可选的环境安装脚本和固定工具版本 |

生成代码与手写源码分开存放。工具链和目标库由开发者准备，构建命令不会自动安装。

## 参与贡献

欢迎提交问题、修复和示例。报告问题时，请提供最小复现、使用的执行后端，以及预期的生命周期行为。开发环境和测试命令见[贡献指南](CONTRIBUTING.zh-CN.md)，变更记录见 [Changelog](CHANGELOG.md)。

## 许可证

Cordis-X 使用 [Apache-2.0](LICENSE) 许可证。版权声明见 [NOTICE](NOTICE)，仓库内第三方依赖及其许可证见[第三方声明](THIRD_PARTY_NOTICES.md)。
