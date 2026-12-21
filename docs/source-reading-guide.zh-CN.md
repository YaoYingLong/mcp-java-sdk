# MCP Java SDK 源码阅读指引

本文面向有 Java 基础、希望沿真实调用链理解 SDK 的读者。依据当前 checkout 的 `2.2.1-SNAPSHOT` 源码整理，起始提交为 `79c74be6`。文中协议版本和行为描述仅指这份源码，不能据此判断其他版本或其他语言 SDK 的实现。

建议先读传统 API 的一次工具调用，建立“业务 API → 会话 → 传输 → 对端分发”的分层认识，再读 modern API 如何改为按请求携带上下文。源码中的新增中文注释保留了原英文说明，重点解释职责、参数来源、执行时机和边界；不是每个 getter 或 builder setter 的逐行翻译。

## 1. 先认清两套 API

同名类必须连包名一起看。两套实现共处 `mcp-core`，但模型、客户端、服务端和传输接口不能互换。

| 观察点 | 传统 API（legacy） | modern API |
| --- | --- | --- |
| 客户端 | `io.modelcontextprotocol.client` | `io.modelcontextprotocol.modern.client` |
| 服务端 | `io.modelcontextprotocol.server` | `io.modelcontextprotocol.modern.server` |
| 数据模型 | `spec.McpSchema`，内含 JSON-RPC 信封 | `modern.McpSchema` 和 `modern.JsonRpc` 分离 |
| 启动流程 | `initialize` 请求与 `notifications/initialized` 通知 | 不执行初始化握手，每个请求带协议元数据 |
| 会话 | `McpClientSession`、`McpServerSession` 等 | 不使用传统 MCP 会话模型 |
| 服务端要求额外输入 | 通过 exchange 发 sampling、elicitation 等反向请求 | 返回 `InputRequiredResult`，客户端携带答案再次请求 |
| 工具来源 | 注册 `ToolSpecification`，SDK 保存定义与处理器 | 由业务 repository 提供列表、查询和执行对象 |
| 传输所有权 | 客户端关闭流程会关闭其 transport | 客户端与 transport 分离，由创建 transport 的一方负责关闭 |

当前传统 `ProtocolVersions` 列出 `2024-11-05` 至 `2025-11-25` 的四个版本；modern 的版本常量为 `2026-07-28`。实际可用版本还要看所选传输和 builder 配置。传统 `McpStatelessAsyncServer` 虽也叫 stateless，仍使用传统模型，不等同于 `modern.server.McpServer`。

## 2. 仓库地图与第一遍阅读范围

以 [根 pom.xml](../pom.xml) 的模块列表为准：

| 模块/目录 | 负责什么 | 初读建议 |
| --- | --- | --- |
| [mcp-core](../mcp-core/src/main/java/io/modelcontextprotocol) | 两套 API、协议模型、会话、传输、JSON 抽象 | 主阅读对象 |
| [mcp](../mcp/pom.xml) | 聚合 core 与 Jackson 3 依赖，并提供 JPMS 模块声明 | 读 pom 即可；当前是 jar，不是 pom-only |
| [mcp-json-jackson2](../mcp-json-jackson2/src/main/java/io/modelcontextprotocol/json) | Jackson 2 映射和 JSON Schema 校验 | 与 Jackson 3 对照阅读 |
| [mcp-json-jackson3](../mcp-json-jackson3/src/main/java/io/modelcontextprotocol/json) | Jackson 3 映射和 JSON Schema 校验 | 在理解传输后阅读 |
| [mcp-bom](../mcp-bom/pom.xml) | 依赖版本管理 | 初读可跳过 |
| [mcp-test](../mcp-test/src) | 共享测试基类、跨实现测试、集成测试 | 用作可执行调用示例 |
| [conformance-tests](../conformance-tests) | 协议一致性测试用客户端和服务端 | 最后看真实装配方式 |

当前没有独立的 `mcp-json` 构建模块，JSON 抽象位于 `mcp-core` 的 `json` 包。不要仅凭旧说明中的模块名寻找源码。

建议分六遍读，每遍完成一个可验证目标：

1. **建立消息模型**：读 `McpSchema` 的三类 JSON-RPC 信封和工具请求/响应，能手写一次 `tools/call` 消息。
2. **读客户端入口**：读 `McpClient`、`McpSyncClient.callTool`、`McpAsyncClient.callTool`，能说明 builder 参数最终传给谁。
3. **读握手和消息关联**：读 `LifecycleInitializer`、`McpClientSession`，能说明首次调用、并发初始化和响应匹配。
4. **读服务端分发**：读 `McpServer`、`McpAsyncServer`、`McpServerFeatures` 和两类 server session，能跟到用户工具回调。
5. **替换传输观察边界**：先 stdio，再 Streamable HTTP，最后旧 SSE；能指出哪些逻辑属于 transport，哪些属于 session。
6. **对比 modern**：从请求 `_meta` 到 feature，再到多轮输入，能解释为何不再需要传统握手和会话。

## 3. 第一条主线：传统工具调用

主要源码入口：

- [McpClient.java](../mcp-core/src/main/java/io/modelcontextprotocol/client/McpClient.java)：`sync/async`、`SyncSpec/AsyncSpec.build`。
- [McpSyncClient.java](../mcp-core/src/main/java/io/modelcontextprotocol/client/McpSyncClient.java)：`callTool`、`withProvidedContext`。
- [McpAsyncClient.java](../mcp-core/src/main/java/io/modelcontextprotocol/client/McpAsyncClient.java)：`callTool`、`validateToolResult`、`listTools`。
- [McpClientSession.java](../mcp-core/src/main/java/io/modelcontextprotocol/spec/McpClientSession.java)：`sendRequest` 和入站消息分支。
- [McpAsyncServer.java](../mcp-core/src/main/java/io/modelcontextprotocol/server/McpAsyncServer.java)：`toolsCallRequestHandler`。

```mermaid
sequenceDiagram
    participant App as Java 应用
    participant Client as McpAsyncClient
    participant CS as McpClientSession
    participant Wire as 两端 Transport
    participant SS as ServerSession
    participant Handler as 工具处理器
    App->>Client: callTool(CallToolRequest)
    Note over Client: 先确保初始化完成，再检查 tools 能力
    Client->>CS: sendRequest(method, params, TypeRef)
    CS->>CS: 登记 id 对应的等待者
    CS->>Wire: JSONRPCRequest
    Wire->>SS: 已解码的请求
    SS->>Handler: 路由 tools/call，查找工具并校验参数
    Handler-->>SS: CallToolResult
    SS-->>Wire: JSONRPCResponse，复用请求 id
    Wire-->>CS: 响应
    CS->>CS: 匹配等待者并转换 result
    CS-->>Client: CallToolResult
    Client-->>App: 校验后的工具结果
```

### 3.1 构建参数如何进入运行对象

`McpClient.sync(transport)` 返回同步配置对象；`requestTimeout`、`initializationTimeout`、`clientInfo`、能力和回调先保存在配置中。`build()` 把配置组装成异步客户端，再以 `McpSyncClient` 包装。同步方法最终调用 delegate 的异步方法并 `block()`，不是第二套协议实现。

客户端的同步回调通过 [McpClientFeatures](../mcp-core/src/main/java/io/modelcontextprotocol/client/McpClientFeatures.java) 适配为异步回调；服务端有相应的 `McpServerFeatures` 适配。不要把“API 名称含 Sync”理解成所有工作都在应用当前线程上运行。

构造 transport、构造 client、建立收信通道、完成 MCP 握手是不同步骤。尤其不能把 `build()` 视为已获得服务端能力。

### 3.2 请求的每层表示

以名为 `echo` 的工具为例，参数在各层的形式是：

| 所在层 | 主要数据 | 来源/用途 |
| --- | --- | --- |
| 应用 | `CallToolRequest` | name=`echo`，arguments=`Map.of("text", "你好")` |
| 客户端 | method=`tools/call` 与结果 `TypeRef<CallToolResult>` | 方法常量决定远端路由，TypeRef 决定本地结果转换 |
| 会话 | `JSONRPCRequest` | 自动生成 id，params 就是上面的请求对象 |
| 传输 | JSON 文本或字节 | mapper 编码，经 stdio 或 HTTP 发送 |
| 服务端 | `CallToolRequest` | `convertValue(params, TypeRef)` 恢复方法参数 |
| 处理器 | exchange + request | exchange 用于当前会话交互，request 承载调用参数 |
| 返回链路 | `CallToolResult` → response.result | 同一 id 将响应交回最初的请求等待者 |

对应的线上消息形状如下，示例 id 仅用于说明，并非 SDK id 的固定格式：

```json
{"jsonrpc":"2.0","id":"demo-1","method":"tools/call","params":{"name":"echo","arguments":{"text":"你好"}}}
```

```json
{"jsonrpc":"2.0","id":"demo-1","result":{"content":[{"type":"text","text":"你好"}],"isError":false}}
```

### 3.3 客户端如何知道响应属于谁

`McpClientSession.sendRequest` 生成 id，订阅时把 `id → MonoSink` 放入 `pendingResponses`，然后发送请求。入站响应按 id 取出等待者并完成它；因此发送结束与业务结束是两个独立信号。

先登记等待者再发送，是为了不丢失快速返回的响应。响应的 `result` 初步解码后可能只是 Map，随后通过 transport 的 `unmarshalFrom` 和调用方传入的 `TypeRef` 转成 `CallToolResult`。

这里有两个值得直接看源码的边界：id 在调用 `sendRequest` 时生成，不是在每次订阅时生成；请求超时只限制等待，本实现没有在取消/超时回调中移除等待表项，也没有自动发送协议取消通知。表项在响应到达、发送失败或会话关闭时清理。不能把超时解释为远端工具已停止执行。

### 3.4 服务端在哪里找到用户代码

[McpServer](../mcp-core/src/main/java/io/modelcontextprotocol/server/McpServer.java) 负责构建；[McpServerFeatures](../mcp-core/src/main/java/io/modelcontextprotocol/server/McpServerFeatures.java) 把工具定义和执行函数绑定；`McpAsyncServer` 按能力建立方法名到 handler 的路由表。

`toolsCallRequestHandler` 执行顺序为：转换 params → 按 name 查 specification → 用 `ToolInputValidator` 校验输入 → 调用 `callHandler().apply(exchange, request)`。`McpSchema.Tool` 只保存定义，不执行工具；真正用户函数在 specification 内。

未知工具返回 JSON-RPC `INVALID_PARAMS`。工具 schema 校验不通过时则返回 `CallToolResult.isError=true`，不进入工具回调。是否执行输入校验由服务端配置与 validator 决定。

## 4. 第二条主线：初始化与双向调用

入口是 [LifecycleInitializer.withInitialization](../mcp-core/src/main/java/io/modelcontextprotocol/client/LifecycleInitializer.java)。业务调用也会经过它，所以第一次业务操作可触发初始化；显式调用 `initialize()` 则便于单独观察握手。

1. 订阅时以原子引用选出本轮初始化者，其他并发订阅者等待相同初始化结果。
2. 创建 `McpClientSession`，将入站分发器接入 transport。`connect` 的完成只表示传输准备就绪。
3. 从 transport 支持版本列表取最后一项作为首选版本，发送 `InitializeRequest`，其中携带客户端信息和能力。
4. 服务端返回 `InitializeResult`。客户端核对返回版本是否在支持列表内，而非要求必须等于首选版本。
5. 客户端发送 `notifications/initialized`；协商后的版本通过 Reactor Context 传给后续传输操作。
6. 缓存结果、运行初始化后置钩子，然后完成共享初始化信号。缓存结果可见与全部后置工作完成不是同一个时刻。

初始化超时与请求超时分别存在，前者覆盖初始化及后置钩子，后者约束具体 RPC。排查“工具还没执行就超时”时，先确认卡在握手还是工具请求。

服务端的 [McpServerSession](../mcp-core/src/main/java/io/modelcontextprotocol/spec/McpServerSession.java) 和 [McpStreamableServerSession](../mcp-core/src/main/java/io/modelcontextprotocol/spec/McpStreamableServerSession.java) 都需要结合状态与处理器阅读。服务端收到客户端 initialized 通知后放行等待初始化的 exchange。

传统协议的客户端也能接收请求。例如工具处理器通过 [McpAsyncServerExchange](../mcp-core/src/main/java/io/modelcontextprotocol/server/McpAsyncServerExchange.java) 发出 sampling/elicitation 请求，客户端 session 再把请求分发给应用配置的回调。不要把 client session 的入站处理简化成“只接收工具响应”。

## 5. 第三条主线：传输、会话与资源生命周期

先读 [McpTransport](../mcp-core/src/main/java/io/modelcontextprotocol/spec/McpTransport.java) 与 [McpClientTransport](../mcp-core/src/main/java/io/modelcontextprotocol/spec/McpClientTransport.java)，再看具体实现。

| 传输 | 客户端入口 | 服务端入口 | 重点观察 |
| --- | --- | --- | --- |
| stdio | [StdioClientTransport](../mcp-core/src/main/java/io/modelcontextprotocol/client/transport/StdioClientTransport.java) | [StdioServerTransportProvider](../mcp-core/src/main/java/io/modelcontextprotocol/server/transport/StdioServerTransportProvider.java) | 子进程、stdin/stdout 按行 JSON、stderr、读写调度器 |
| Streamable HTTP | [HttpClientStreamableHttpTransport](../mcp-core/src/main/java/io/modelcontextprotocol/client/transport/HttpClientStreamableHttpTransport.java) | [HttpServletStreamableServerTransportProvider](../mcp-core/src/main/java/io/modelcontextprotocol/server/transport/HttpServletStreamableServerTransportProvider.java) | POST/GET/DELETE、session header、JSON/SSE 响应分支 |
| 旧 SSE | [HttpClientSseClientTransport](../mcp-core/src/main/java/io/modelcontextprotocol/client/transport/HttpClientSseClientTransport.java) | [HttpServletSseServerTransportProvider](../mcp-core/src/main/java/io/modelcontextprotocol/server/transport/HttpServletSseServerTransportProvider.java) | SSE 获取 message endpoint，再 POST 发消息 |
| 传统无状态 HTTP | 结合实际客户端响应处理阅读 | [HttpServletStatelessServerTransport](../mcp-core/src/main/java/io/modelcontextprotocol/server/transport/HttpServletStatelessServerTransport.java) | 与 [DefaultMcpStatelessServerHandler](../mcp-core/src/main/java/io/modelcontextprotocol/server/DefaultMcpStatelessServerHandler.java) 的分工 |

stdio 中 stdout 承载协议 JSON，业务日志应走 stderr 等独立通道；客户端创建的子进程及其输入输出流由该 transport 管理。阅读发送方法时留意：当前 `StdioClientTransport.sendMessage` 在方法调用时就尝试入队，不能套用“所有返回 Mono 的方法都没有即时副作用”。

Streamable HTTP 要区分三种对象：

- **协议 session**：保存初始化状态、请求等待者，执行方法分发。
- **传输 session**：[DefaultMcpTransportSession](../mcp-core/src/main/java/io/modelcontextprotocol/spec/DefaultMcpTransportSession.java) 保存 HTTP sessionId 和连接订阅资源。服务端未分配 sessionId 与未初始化不是同一回事。
- **传输 stream**：[DefaultMcpTransportStream](../mcp-core/src/main/java/io/modelcontextprotocol/spec/DefaultMcpTransportStream.java) 跟踪一条 SSE 流的事件游标。SSE event id 与 JSON-RPC request id 用途不同。

恢复流时，客户端保存 last event id 并调用 transport 的重连逻辑。但不能据此断言服务端一定支持历史回放：当前默认 [DefaultMcpStreamableServerSessionFactory](../mcp-core/src/main/java/io/modelcontextprotocol/spec/DefaultMcpStreamableServerSessionFactory.java) 创建的会话，其 `replay` 返回空流。阅读恢复机制必须把两端连起来。

关闭也要沿层次追踪：`McpClientSession.closeGracefully` 使等待响应的请求以错误结束；`McpAsyncClient.closeGracefully` 随后关闭 transport；具体 transport 再释放流、连接、调度器或子进程。接口默认 `close()` 主动订阅关闭流程，不能一概认为方法返回时所有资源都已释放。

## 6. JSON 模型与错误语义

### 6.1 不必从头读完几千行 McpSchema

按下面的顺序跳转即可：

1. `deserializeJsonRpcMessage`：按 method/id/result/error 等字段区分外层消息。
2. `JSONRPCRequest`、`JSONRPCNotification`、`JSONRPCResponse`：请求有 id，通知不等待响应；当前响应构造器要求 result/error 恰有一个非 null。
3. `InitializeRequest/Result`、`ClientCapabilities/ServerCapabilities`：信息、能力声明和协商结果。
4. `Tool`、`CallToolRequest/Result`、`ListToolsResult`：定义、参数、输出、分页。
5. `Content` 的子类型：通过线上 type 区分文本、图片、音频和资源。`ResourceContents` 则采用字段推断，机制不同。
6. 按需阅读 resources、prompts、sampling、elicitation、completion，避免被重复 builder 细节打断主线。

Java record 构造、builder 校验、`@JsonCreator fromJson` 的兼容处理需要分别阅读。比如当前 `CallToolRequest.fromJson` 遇到缺失 name 会补空字符串；后续服务端查找工具才决定能否执行。不要把贡献规范对未来修改的要求当成每个现有 record 已实现的行为。

### 6.2 JSON 库在哪里选出来

[McpJsonMapper](../mcp-core/src/main/java/io/modelcontextprotocol/json/McpJsonMapper.java) 是统一接口；[McpJsonDefaults](../mcp-core/src/main/java/io/modelcontextprotocol/json/McpJsonDefaults.java) 调用 [McpServiceLoader](../mcp-core/src/main/java/io/modelcontextprotocol/util/McpServiceLoader.java) 获取默认 provider。普通 JVM 通过 `META-INF/services` 发现 supplier，OSGi 则可注入 supplier。当前加载器取第一个 provider 并缓存产物，不应依靠多个 provider 的发现顺序做版本选择。

[TypeRef](../mcp-core/src/main/java/io/modelcontextprotocol/json/TypeRef.java) 通过匿名子类父类签名保留泛型类型。`List.class` 无法表达元素类型，而 `new TypeRef<List<Tool>>() {}` 可以把完整类型交给 mapper。

schema 校验有两个独立问题：[JsonSchemaValidator.validateSchema](../mcp-core/src/main/java/io/modelcontextprotocol/json/schema/JsonSchemaValidator.java) 检查规则文档本身，`validate` 检查具体数据是否符合规则。默认 Jackson 实现把 String 输入当 JSON 文本解析，而不是直接视为一个 JSON 字符串值。

### 6.3 三层失败不能混淆

| 失败层次 | 例子 | 调用方看到什么 |
| --- | --- | --- |
| 传输/本地执行 | 连接断开、读取失败、等待超时 | reactive 错误或同步异常，不一定收到线上响应 |
| JSON-RPC | 未知方法、未知工具等参数错误 | response.error，传统客户端转为 `McpError` |
| 工具业务结果 | 输入不符合工具 schema、处理器主动返回失败 | response.result 中 `CallToolResult.isError=true` |

`content` 面向模型/用户的内容块，`structuredContent` 面向程序处理的结构化输出。传统客户端可按缓存的 outputSchema 校验输出；缓存关闭、缺少 schema 或工具本身返回 isError 时，路径不同，见 `validateToolResult`。

## 7. Reactor、线程与上下文的阅读方法

无需先学完 Reactor，先认出本仓库最常见的几种作用：

| 写法 | 在源码中重点问什么 |
| --- | --- |
| `Mono<T>` / `Flux<T>` | 这里描述的是一个结果还是多个事件？谁会订阅？ |
| `defer` / `deferContextual` | 哪段逻辑推迟到订阅？哪些变量已在方法调用时创建？ |
| `map` / `flatMap` / `then` | 转换结果、串联异步操作，还是仅等待前一步完成？ |
| `Sinks.One` / `MonoSink` | 谁持有等待者？响应、失败、关闭分别怎样完成它？ |
| `subscribeOn` | 订阅和同步回调被放在哪个调度器上？ |
| `contextWrite` | 当前订阅携带哪些元数据？内部另起订阅时是否显式传递？ |
| `block()` | 哪个线程在等待？同步门面何时真正启动异步链？ |

传统服务端同步 handler 默认适配到 `boundedElastic`，适合隔离阻塞代码，但不意味着多个请求会串行执行。异步 handler 也不能因为返回 Mono 就被认为内部一定没有阻塞操作。

[McpTransportContext](../mcp-core/src/main/java/io/modelcontextprotocol/common/McpTransportContext.java) 是本地传输元数据，不是线上 `_meta`。异步路径靠 Reactor Context 传递；同步客户端可在调用线程执行 `transportContextProvider`，再把结果写入异步链。ThreadLocal 不会因为业务代码看起来顺序执行就自动跨线程传播。

`DefaultMcpTransportContext` 对 Map 做浅复制，保证键值映射不会随原 Map 增删而改变；它没有深拷贝每个 value 指向的业务对象。

## 8. modern 主线：从单次请求到多轮交互

结合仓库现有 [modern 客户端说明](client-modern.md) 和 [modern 服务端说明](server-modern.md) 阅读。以下类均在 `io.modelcontextprotocol.modern` 下。

### 8.1 一次工具调用

1. [client.McpClient](../mcp-core/src/main/java/io/modelcontextprotocol/modern/client/McpClient.java) 创建同步/异步客户端；构建本身不执行网络 I/O。
2. `client.tool(name)` 生成请求配置；配置 setter 返回新 spec，`arguments` 最终进入工具请求参数。
3. [ClientRequestFactory](../mcp-core/src/main/java/io/modelcontextprotocol/modern/client/ClientRequestFactory.java) 与 requester 把配置转成一次操作；同步/异步驱动分别看 `SyncClientRequester`、`AsyncClientRequester`。
4. [JsonRpcRequestSender](../mcp-core/src/main/java/io/modelcontextprotocol/modern/client/JsonRpcRequestSender.java) 构建 JSON-RPC 信封，通过 [RequestMeta](../mcp-core/src/main/java/io/modelcontextprotocol/modern/client/RequestMeta.java) 合并协议版本、客户端能力和应用元数据。协议版本错误有受限协商重试，不能理解成任意失败都重试。
5. transport 把请求交给 [server.McpServer](../mcp-core/src/main/java/io/modelcontextprotocol/modern/server/McpServer.java)。服务端逐请求检查元数据，再按 method 找 feature，不等待 initialize。
6. [ToolsFeature](../mcp-core/src/main/java/io/modelcontextprotocol/modern/server/feature/ToolsFeature.java) 通过 repository 查工具、检查参数并执行处理器。结果由 server 转成普通 JSON 响应或 SSE 流。

与传统服务端同步适配不同，modern Servlet 普通请求使用 `handleBlocking`，配合 `SyncAdapters` 让同步用户回调留在容器请求线程；`listen` 是例外路径。stdio 使用另一个调度入口。讨论 ThreadLocal 能否使用时，必须先确认具体 transport 和调用入口。

### 8.2 InputRequired 为什么不是普通网络重试

服务端需要用户补充输入时返回 `InputRequiredResult`。客户端读取 inputRequests，调用相应输入 handler，把本轮答案放入 `inputResponses`，并带回本轮的 `requestState` 再次调用原方法。

[MultiRoundTripRequest](../mcp-core/src/main/java/io/modelcontextprotocol/modern/client/MultiRoundTripRequest.java) 管协议状态转换；同步与异步 requester 各自驱动执行。阅读重点是 `inputRequired`、`retryParams`、轮数限制与超时，而不是把循环看成一次请求的透明延长。

`retryParams` 保留原业务参数，同时替换本轮输入答案和服务端状态，不能把前几轮的旧答案无限累积。服务端再次执行 handler，业务代码需要根据恢复状态决定继续哪一步，不能假设 Java 方法栈被保存。

[HmacRequestStateCodec](../mcp-core/src/main/java/io/modelcontextprotocol/modern/server/HmacRequestStateCodec.java) 对恢复状态做完整性保护，并绑定相关请求上下文。签名不是加密，不能把可携带状态当成隐藏敏感信息的容器。要理解跨实例恢复，还应检查各实例配置的 codec/key 是否一致。

modern 的客户端可共享 transport；关闭客户端不等于关闭共享连接池或 stdio 进程。调用代码必须按创建与所有权关系清理 transport。

## 9. 用现有测试做阅读实验

先选不依赖外部进程的单元测试，再读 HTTP/stdio 集成测试。测试中 mock 的返回值也要和真实 transport 契约对照。

| 想验证的问题 | 建议入口 |
| --- | --- |
| id 如何关联、RPC 错误、超时、关闭 | [McpClientSessionTests](../mcp-core/src/test/java/io/modelcontextprotocol/spec/McpClientSessionTests.java) |
| 传输会话的连接资源清理 | [DefaultMcpTransportSessionTests](../mcp-core/src/test/java/io/modelcontextprotocol/spec/DefaultMcpTransportSessionTests.java) |
| 工具输入校验何时返回 isError | [ToolInputValidatorTests](../mcp-core/src/test/java/io/modelcontextprotocol/util/ToolInputValidatorTests.java) |
| 同步客户端上下文与包装 | [McpSyncClientTest](../mcp-core/src/test/java/io/modelcontextprotocol/client/McpSyncClientTest.java) |
| JSON-RPC 消息分类与模型兼容 | [JsonRpcDispatchTests](../mcp-test/src/test/java/io/modelcontextprotocol/spec/JsonRpcDispatchTests.java)、[SchemaEvolutionTests](../mcp-test/src/test/java/io/modelcontextprotocol/spec/SchemaEvolutionTests.java) |
| 完整传统服务端行为 | [AbstractMcpSyncServerTests](../mcp-test/src/main/java/io/modelcontextprotocol/server/AbstractMcpSyncServerTests.java) 及其具体传输子类 |
| modern 多轮参数替换与结果判定 | [MultiRoundTripRequestTests](../mcp-test/src/test/java/io/modelcontextprotocol/modern/client/MultiRoundTripRequestTests.java) |
| modern 状态完整性与非法输入 | [McpServerMrtrTests](../mcp-test/src/test/java/io/modelcontextprotocol/modern/server/McpServerMrtrTests.java) |
| modern Servlet 同步线程边界 | [HttpServletMcpTransportThreadLocalIntegrationTests](../mcp-test/src/test/java/io/modelcontextprotocol/modern/server/transport/HttpServletMcpTransportThreadLocalIntegrationTests.java) |

推荐断点顺序：`McpSyncClient.callTool` → `LifecycleInitializer.withInitialization` → `McpClientSession.sendRequest` → 客户端 `sendMessage` → 服务端 session 请求分支 → `toolsCallRequestHandler` → 用户 handler → 客户端 session 响应分支。首次会多经过握手；第二次观察会更清楚。

重点记录五组值：method/id、params.name/arguments、初始化前后能力、pending map 的增删、当前线程与 transport context。读完应能独立回答：

- 为什么先登记等待者再发送？响应在哪个入口完成等待者？
- 首次并发调用是否各自握手？握手失败后下一次调用如何进入？
- 工具未找到与工具参数不合法为什么走不同错误路径？
- SSE 断开、会话失效、整个客户端关闭分别清理什么？
- modern 下一轮请求保留什么、替换什么，服务端怎样恢复业务步骤？

## 10. 本地验证命令

使用仓库 Maven Wrapper，并先确认它实际使用的 JDK，而不是只看 `java -version`。Windows 下：

```powershell
.\mvnw.cmd -version
.\mvnw.cmd -pl mcp-core,mcp-json-jackson2,mcp-json-jackson3 -am validate
.\mvnw.cmd -pl mcp-core,mcp-json-jackson2,mcp-json-jackson3 -am compile -DskipTests
.\mvnw.cmd -pl mcp-core -am test '-Dtest=McpClientSessionTests,DefaultMcpTransportSessionTests,ToolInputValidatorTests' -Dsurefire.failIfNoSpecifiedTests=false
```

这些是可复用的验证入口，不代表本文列出的所有测试已在当前机器运行。若 Maven 默认落到 Java 8，需要在当前终端选择已安装的 Java 17 或以上 JDK；不要为了阅读源码修改全局 Java 配置。

完整测试使用 `.\mvnw.cmd test`，仓库说明要求 Docker 和 npx。定向测试结果应看 Surefire 的实际执行数和 `target/surefire-reports/TEST-*.xml`，不能把编译成功或测试跳过算成测试通过。

本次注释工作不改变协议字段、签名、控制流、依赖或测试代码。验证重点是注释与实际源码一致、Java 非注释内容不变、链接有效以及格式检查。
