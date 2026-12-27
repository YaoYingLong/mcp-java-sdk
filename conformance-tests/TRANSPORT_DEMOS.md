# 用订单查询对比三种 MCP 传输

三个示例都只提供 `lookup_order`。先运行 Legacy stdio，再切到旧 HTTP + SSE，观察相同的工具代码如何经过不同的传输。最后换成 Modern stdio，对比握手、工具注册和进程关闭。

| 示例 | 客户端入口 | 服务端入口 | 本分支预期输出 |
| --- | --- | --- | --- |
| Legacy stdio | [StdioClient](client-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/client/StdioClient.java) | [StdioServer](server-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/server/StdioServer.java) | `initialize=2025-11-25` |
| 旧 HTTP + SSE | [SseClient](client-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/client/SseClient.java) | [SseServer](server-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/server/SseServer.java) | `initialize=2024-11-05` |
| Modern stdio | [ModernStdioClient](client-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/client/ModernStdioClient.java) | [ModernStdioServer](server-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/server/ModernStdioServer.java) | `discover=[2026-07-28]` |

这些是本地教学程序，使用同步 API、Jackson 3 和内存订单数据，无需 Docker、npx、外部订单系统或 `MCP_CONFORMANCE_SCENARIO`。现有 [Streamable HTTP](server-servlet/README.md) 和 [Modern HTTP](server-servlet-modern/README.md) 一致性测试仍使用各自的入口。

## 构建

以下 PowerShell 命令从仓库根目录运行。使用 JDK 17 或更高版本，按本机安装目录设置当前终端的 `JAVA_HOME`。

```powershell
$env:JAVA_HOME = 'C:\Program Files\Java\jdk-17'
.\mvnw.cmd -version
$modules = 'conformance-tests/server-transport-demo,conformance-tests/client-transport-demo'
.\mvnw.cmd -pl $modules -am package -DskipTests
```

如果上游模块（如 `mcp-core`）的格式检查阻断构建，可以先单独校验示例模块。校验成功后，下面的打包命令只为本次本地联调跳过整个构建中的格式检查。

```powershell
.\mvnw.cmd -pl $modules validate
if ($LASTEXITCODE -ne 0) { throw 'Demo format validation failed' }
.\mvnw.cmd -pl $modules -am package -DskipTests "-Dspring-javaformat.validate.skip=true"
```

每个模块生成一个包含运行依赖的 JAR，通过 `-cp` 和完整类名选择入口。请使用下面指定的文件，避开 `original-*.jar` 和 `*-sources.jar`。每次修改 stdio 服务端后都要重新打包，因为客户端启动的是 JAR 中的类。

## 运行

在客户端终端执行一次下面的准备命令。JDK 17 在 Windows 上的默认编码可能是 GBK，示例运行时显式指定 UTF-8。

```powershell
$env:JAVA_HOME = 'C:\Program Files\Java\jdk-17'
$java = Join-Path $env:JAVA_HOME 'bin\java.exe'
$serverJar = (Resolve-Path 'conformance-tests/server-transport-demo/target/server-transport-demo.jar').Path
$clientJar = (Resolve-Path 'conformance-tests/client-transport-demo/target/client-transport-demo.jar').Path
$clientPackage = 'io.modelcontextprotocol.conformance.demo.client'
```

### 1. Legacy stdio

只启动客户端。最后一个参数是服务端 JAR 的路径。

```powershell
& $java "-Dfile.encoding=UTF-8" -cp $clientJar "$clientPackage.StdioClient" $serverJar
```

[DemoInputs.serverParameters](client-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/client/DemoInputs.java) 把当前 Java 可执行文件作为命令，再按顺序传入 `-Dfile.encoding=UTF-8`、`-cp`、`args[0]` 的绝对路径和服务端主类。SDK 使用 `ProcessBuilder` 启动子 JVM，无需手工拼接带引号的命令行。

`client.initialize()` 建立会话时触发 `StdioClientTransport.connect()`，此时才启动服务端。服务端在 `build()` 安装会话工厂时启动后台读写线程。客户端向子进程 stdin 写请求，从 stdout 逐行读取 JSON-RPC。日志和进程号走 stderr，避免日志混入协议数据。不要再从服务端主线程读取 stdin。

### 2. 旧 HTTP + SSE

另开一个 PowerShell 终端，在仓库根目录启动服务端，等待终端打印监听地址。

```powershell
$env:JAVA_HOME = 'C:\Program Files\Java\jdk-17'
$java = Join-Path $env:JAVA_HOME 'bin\java.exe'
$serverJar = (Resolve-Path 'conformance-tests/server-transport-demo/target/server-transport-demo.jar').Path
$serverPackage = 'io.modelcontextprotocol.conformance.demo.server'
& $java "-Dfile.encoding=UTF-8" -cp $serverJar "$serverPackage.SseServer"
```

回到客户端终端执行下面的命令。可以多次启动客户端。完成自动验证后，在服务端终端按 Enter 停止 Tomcat。

```powershell
& $java "-Dfile.encoding=UTF-8" -cp $clientJar "$clientPackage.SseClient"
```

默认只监听 `127.0.0.1:8082`。若端口被占用，在两端的 `-cp` 前均加入 `"-Dport=18082"`，并同步调整下文的端口。服务端校验 Host 和 Origin，仅用于本机学习。

可用 `curl.exe -N http://127.0.0.1:8082/sse` 单独观察第一个事件，按 Ctrl+C 结束观察。每次 GET 会建立自己的会话。

```text
event: endpoint
data: /messages?sessionId=...
```

```mermaid
sequenceDiagram
    participant C as SseClient
    participant S as SseServer
    C->>S: GET /sse
    S-->>C: endpoint /messages?sessionId=abc
    C->>S: POST /messages?sessionId=abc (initialize)
    S-->>C: HTTP 200
    S-->>C: SSE message (InitializeResult)
    C->>S: POST notifications/initialized
    S-->>C: HTTP 200
    C->>S: POST tools/list
    S-->>C: SSE message (ListToolsResult)
    C->>S: POST tools/call
    S-->>C: SSE message (CallToolResult)
```

这两个路径映射到同一个异步 Servlet，共享会话表。客户端只配置 `/sse`，SDK 会校验并使用 `endpoint` 事件里的地址。POST 的成功响应表示消息已接收，业务结果从原 GET 事件流返回，两条通道的到达顺序可能不同。

旧 SSE 的两个传输类均已弃用。现有 Streamable HTTP 示例使用单个 `/mcp` 端点，也可通过 SSE 返回事件。区分两种协议时重点观察是否先通过 `endpoint` 事件发现 POST 地址。

### 3. Modern stdio

```powershell
& $java "-Dfile.encoding=UTF-8" -cp $clientJar "$clientPackage.ModernStdioClient" $serverJar
```

`StdioMcpClientTransport.builder(...).start()` 直接拉起子 JVM。客户端显式调用可选的 `discover()` 查看支持版本，每个请求自行携带协议元数据，无需 Legacy 的 `initialize` 握手。Modern 服务端用守护线程读写，主线程通过 `start().block()` 等待结束。客户端使用 try-with-resources 关闭传输，子进程从 stdin 读到 EOF 后退出。

## 预期结果

三组客户端都会发现同一个工具，并依次发起三次调用。下面只列出共同的输出和 Legacy 的参数校验信息前缀。

```text
tools=[lookup_order]
[A100] error=false SHIPPED
[A404] error=true ORDER_NOT_FOUND
[] error=true Tool (lookup_order) input validation failed: ...
```

- `A100` 是示例中唯一已发货的订单。
- `A404` 符合输入约束，进入 [Orders.lookup](server-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/server/Orders.java) 后返回业务错误。
- 空字符串违反 `minLength: 1`。SDK 在调用业务处理器前返回 `isError=true`，Modern 的提示以 `Invalid arguments:` 开头。可以在 `Orders.lookup` 设置断点，确认只有前两次调用进入方法。

两个 Legacy 示例共用 `LegacyServer.create()`。由于查询仅涉及内存，示例使用 `immediateExecution(true)` 在当前线程执行工具，避免 Tomcat 停止时共享工作线程仍引用应用的类加载器。如果改成阻塞式数据库或网络调用，请移除此设置，使用 SDK 默认的工作线程。

Legacy 客户端成功结束时打印 `Client closed`，Modern 打印 `Transport closed`。日志另走 stderr。Windows 上 Legacy 的 `StdioClientTransport.closeGracefully()` 在完成调用后会执行 `Process.destroy()` 并等待退出，可能记录子进程退出码 1 的警告。请结合客户端退出码、业务输出和启动时打印的子进程 PID 判断，若客户端本身非零退出则应排查失败。

## 自动验证

让 SSE 服务端保持运行，在执行过准备命令的客户端终端运行下列检查。脚本断言三组实际客户端的退出码、协议版本、工具发现、三种调用结果和关闭标记。若换了 SSE 端口，在 `$lines = ...` 前加入 `if (-not $Stdio) { $parameters = @('-Dport=18082') + $parameters }`。

```powershell
function Test-TransportDemo {
    param(
        [string] $ClientClass,
        [string] $ExpectedProtocol,
        [string] $ExpectedClose,
        [string] $ValidationPattern,
        [switch] $Stdio
    )

    $parameters = @(
        '-Dfile.encoding=UTF-8'
        '-cp'
        $clientJar
        "$clientPackage.$ClientClass"
    )

    if ($Stdio) {
        $parameters += $serverJar
    }

    $lines = @(& $java @parameters)
    if ($LASTEXITCODE -ne 0) {
        throw "$ClientClass exited with code $LASTEXITCODE"
    }

    $expected = @(
        $ExpectedProtocol
        'tools=[lookup_order]'
        '[A100] error=false SHIPPED'
        '[A404] error=true ORDER_NOT_FOUND'
        $ExpectedClose
    )

    foreach ($line in $expected) {
        if ($lines -cnotcontains $line) {
            throw "$ClientClass missing output $line"
        }
    }

    if (-not ($lines -cmatch $ValidationPattern)) {
        throw "$ClientClass did not report the expected validation error"
    }

    Write-Host "$ClientClass PASS"
}

Test-TransportDemo `
    -ClientClass 'StdioClient' `
    -ExpectedProtocol 'initialize=2025-11-25' `
    -ExpectedClose 'Client closed' `
    -ValidationPattern '^\[\] error=true Tool \(lookup_order\) input validation failed:' `
    -Stdio

Test-TransportDemo `
    -ClientClass 'SseClient' `
    -ExpectedProtocol 'initialize=2024-11-05' `
    -ExpectedClose 'Client closed' `
    -ValidationPattern '^\[\] error=true Tool \(lookup_order\) input validation failed:'

Test-TransportDemo `
    -ClientClass 'ModernStdioClient' `
    -ExpectedProtocol 'discover=[2026-07-28]' `
    -ExpectedClose 'Transport closed' `
    -ValidationPattern '^\[\] error=true Invalid arguments:' `
    -Stdio
```

预期依次看到 `StdioClient PASS`、`SseClient PASS` 和 `ModernStdioClient PASS`。

还可以手动验证异常处理和进程边界。

- 去掉任一 stdio 客户端最后的 JAR 参数，或传入不存在的文件，程序会给出参数错误并非零退出。
- 用启动日志中的数字替换 `Get-Process -Id 12345` 的示例 PID，客户端退出后应查不到对应的服务端进程。
- 在 SSE 服务端按 Enter，确认该进程退出，再运行 SSE 客户端应连接失败并非零退出。重新启动服务端应能复用同一端口。

## 源码调试路线

在 IDEA 中导入根 Maven 工程，给 stdio 客户端的 **Program arguments** 填入带引号的服务端 JAR 绝对路径，在 **VM options** 中设置 `-Dfile.encoding=UTF-8`。stdio 服务端运行在另一个 JVM，需要调试服务端时可用 IDEA 的子进程自动附加调试功能。SSE 两端可分别 Debug 启动。

1. 在 [LegacyClient.run](client-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/client/LegacyClient.java) 跟进 `initialize()`。观察 `LifecycleInitializer.doInitialize()` 创建 `McpClientSession`、调用传输的 `connect()`、协商版本并发送 `notifications/initialized`。
2. 从 [LegacyServer.create](server-transport-demo/src/main/java/io/modelcontextprotocol/conformance/demo/server/LegacyServer.java) 进入 `McpServer.sync(provider).build()`，观察 `StdioServerTransportProvider.setSessionFactory()` 如何创建会话。调用工具时跟进 `McpClientSession.sendRequest()`、`McpServerSession.handle()` 和 `McpAsyncServer` 的输入校验。
3. 切换到 SSE，再次运行同一套 Legacy 业务流程。对照 `HttpClientSseClientTransport.connect()`、`sendMessage()` 与 `HttpServletSseServerTransportProvider.doGet()`、`doPost()`，再与现有 `ConformanceServlet` 的 `/mcp` 端点比较。
4. 切换到 Modern stdio，观察 `StdioMcpClientTransport.start()` 和 `StdioMcpTransport.start()`。从 `ToolsFeature` 跟进 `ModernStdioServer.list()` 与 `find()`。最后对照现有 `ModernConformanceClient` 和 `ModernConformanceServlet`，区分协议层与 HTTP 传输层的职责。
