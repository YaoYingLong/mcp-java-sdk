---
date: 2026-12-25
slug: mcp-java-client-server-scenarios
draft: true
categories:
  - Java
  - MCP
---

# MCP Java SDK 实战——一个订单查询工具的六种客户端与服务端接法

客服问“订单 A100 发货了吗？”你写了一个 Java 方法，查到状态是 `SHIPPED`。接下来，三个团队都想用它。

桌面助手希望打开应用就能查，关掉应用时本地服务也跟着退出。客服工作台有几百个坐席，希望所有人访问同一个地址。另一个团队已经有一套老客户端，启动时先连 `/sse`，把地址改成 `/mcp` 就连不上了。

同一个方法，为什么不能只换个 URL？

答案藏在客户端发出的第一条消息里。**先看对端怎么开始通信，再决定服务跑在哪儿、是否需要反向交互，最后才选同步还是异步。** 本文用同一份订单数据，让六组 Java 客户端和服务端真正连起来。全程不需要模型密钥，也不需要先接入 AI 框架。

<!-- more -->

> 代码基于 [MCP Java SDK](https://github.com/modelcontextprotocol/java-sdk) 的 `2.2.1-SNAPSHOT` 源码，本文所读分支的提交为 `c1514c03`，使用 JDK 17。Legacy 和 Modern 沿用仓库的命名。协议日期表示两端遵守的通信约定，SDK 版本号表示 Java 依赖的版本。示例用内存数据模拟订单系统。

只想选型，可以先看第一节的配对表和第七节的同步、异步对照。想动手跑，第二至五节共用一个示例工程。已经遇到连接、参数或超时问题，可以直接看第八节。

## 一、从第一条消息选对客户端

先把三个角色放回客服工作台。

- **宿主应用**（Host）管理用户身份、对话和模型，决定哪些工具可以交给模型、哪些操作需要用户确认。
- **MCP 客户端**（Client）替宿主访问某一个 MCP 服务。它可以列出工具、传递参数、接收结果，也可以在协议允许时处理服务端的请求。
- **MCP 服务端**（Server）把订单系统开放成一组有名称、有参数约束的能力，负责实际查询和数据访问控制。

一个工作台可以同时持有订单和物流两个客户端。即使两个服务都提供 `lookup`，宿主也得记住“这个工具来自哪个连接”。本文直接由 Java 调用工具，把模型选择工具这一步留给宿主。

### 六种常见配对

| 业务约束 | Java 客户端传输 | Java 服务端传输 | 看哪条链路 |
| --- | --- | --- | --- |
| 桌面应用自己拉起本地程序，对端要握手 | `StdioClientTransport` | `StdioServerTransportProvider` | Legacy stdio |
| 多人共用远程服务，需要会话、反向请求或资源订阅 | `HttpClientStreamableHttpTransport` | `HttpServletStreamableServerTransportProvider` | Legacy 有状态 HTTP |
| 旧客户端仍会握手，后端只做独立查询 | `HttpClientStreamableHttpTransport` | `HttpServletStatelessServerTransport` | Legacy 无状态 HTTP |
| 旧系统先从事件流获取消息提交地址 | `HttpClientSseClientTransport` | `HttpServletSseServerTransportProvider` | 已弃用的 HTTP + SSE |
| 两端采用 Modern，本地子进程提供工具 | `StdioMcpClientTransport` | `StdioMcpTransport` | Modern stdio |
| 两端采用 Modern，按租户提供不同工具目录 | `HttpClientMcpTransport` | `HttpServletMcpTransport` | Modern HTTP |

两套 API 都叫 `McpClient`、`McpServer`，导入时要看完整包名。前四行在 `io.modelcontextprotocol` 下使用 `client`、`server` 和 `spec.McpSchema`。后两行在 `io.modelcontextprotocol.modern` 下使用 `client`、`server` 和 `McpSchema`。两套工具请求、响应和传输接口不能混用，进程启动参数 `ServerParameters` 和 JSON 映射器等基础设施可以共用。

### 抓到一条请求，怎么判断是哪一组？

1. 先 `GET /sse`，收到 `event: endpoint` 后才知道往哪里 POST，优先查旧 SSE。这里的两个路径都可配置。
2. 第一条 JSON-RPC 请求是 `initialize`，走 Legacy。再看传输是标准输入输出，还是向一个 HTTP 端点 POST。HTTP 初始化响应里有 `Mcp-Session-Id` 时，后续请求要带回它。
3. 直接发 `tools/list`、`tools/call` 或 `server/discover`，且 `params._meta` 里带版本和客户端能力，符合本仓库的 Modern。用 HTTP 时还能看到 `Mcp-Method` 等请求头。

只看到 `Content-Type: text/event-stream` 无法判定是旧 SSE。两代 Streamable HTTP 都可以用 SSE 承载事件。只看到 `/mcp` 也无法判定协议版本。

| 这份源码里的默认组合 | 协议版本 |
| --- | --- |
| Legacy stdio | `2024-11-05`、`2025-03-26`、`2025-06-18`、`2025-11-25` |
| Legacy Streamable HTTP，两类服务端 | `2025-03-26`、`2025-06-18`、`2025-11-25` |
| 旧 SSE | `2024-11-05` |
| Modern stdio、HTTP | `2026-07-28` |

Legacy 客户端先提出所选传输支持列表的最后一个版本，再检查服务端返回值是否也在列表中。Modern 没有这次握手。两代端点要同时服务时，可以让 `/legacy/mcp` 和 `/modern/mcp` 分别挂不同的 Servlet，共用底层订单查询方法。

## 二、先跑通一个本地订单助手

### 准备独立示例工程

为了复现这份快照，先在 SDK 仓库根目录用 Maven Wrapper 构建本地依赖。Windows 使用 `.\mvnw.cmd`，macOS 和 Linux 使用 `./mvnw`。确认 Maven 输出的 Java 版本至少为 17。下文示例工程的 `mvn` 命令建议使用与仓库 Wrapper 一致的 Maven 3.9.x。

```powershell
.\mvnw.cmd -version
.\mvnw.cmd -pl mcp -am install -DskipTests '-Dspring-javaformat.validate.skip=true'
```

这个带阅读注释的快照有 Java 格式检查不通过的文件。最后一个参数仅供本地复现实验时跳过格式校验，不会改写源码。构建其他已通过格式检查的版本时可以省略它。

另建一个空目录作为示例工程，放入下面的 `pom.xml`。`mcp` 会带入 `mcp-core` 和 Jackson 3 绑定。嵌入式 Tomcat 用于后面的 HTTP 例子，版本沿用本仓库。只跑本节的两个 Java 文件时可以去掉 Tomcat 依赖。`SNAPSHOT` 依赖来自上一步的本地构建，换用其他 SDK 版本时需要核对 API。

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>example</groupId>
  <artifactId>order-mcp-demo</artifactId>
  <version>1.0.0</version>
  <properties>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    <maven.compiler.release>17</maven.compiler.release>
  </properties>
  <dependencies>
    <dependency>
      <groupId>io.modelcontextprotocol.sdk</groupId>
      <artifactId>mcp</artifactId>
      <version>2.2.1-SNAPSHOT</version>
    </dependency>
    <dependency>
      <groupId>org.apache.tomcat.embed</groupId>
      <artifactId>tomcat-embed-core</artifactId>
      <version>11.0.27</version>
    </dependency>
  </dependencies>
  <build>
    <plugins>
      <plugin>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.16.0</version>
      </plugin>
    </plugins>
  </build>
</project>
```

下文的完整 Java 文件都放在示例工程的 `src/main/java/` 下，不声明 `package`。如果只想试其中一种接法，可以按下表挑选文件。

| 入口类 | 还需复制的类 | 能观察到什么 |
| --- | --- | --- |
| `LegacyDemo` | `Orders` | 子进程启动、握手、工具发现、两种业务结果 |
| `LegacyHttp` | `Orders`、`LegacyDemo`、`Loopback` | 有状态 HTTP、无状态 HTTP、旧 SSE 依次运行 |
| `ModernDemo` | `Orders`、`LegacyDemo`、`Loopback` | stdio 与 HTTP 各收到进度及最终结果 |
| `SupportDemo` | `Orders`、`LegacyDemo`、`Loopback` | 组合工具、资源和提示词 |

### Orders.java 只关心订单和输入约束

```java
import java.util.List;
import java.util.Map;

final class Orders {
    static final String NAME = "lookup_order";
    static final Map<String, Object> SCHEMA = Map.of(
        "type", "object",
        "properties", Map.of("orderId", Map.of("type", "string", "minLength", 1)),
        "required", List.of("orderId"),
        "additionalProperties", false);

    static String status(Map<String, Object> arguments) {
        return "A100".equals(arguments.get("orderId")) ? "SHIPPED" : null;
    }
}
```

这里刻意保留两类失败。传空字符串违反参数约束，应该在进入 `status` 前失败。传 `A404` 满足约束，但订单不存在，只有查询之后才知道。稍后可以用这两种输入验证错误处理。

### LegacyDemo.java 同一个类启动两个 JVM

```java
import java.util.Map;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.transport.ServerParameters;
import io.modelcontextprotocol.client.transport.StdioClientTransport;
import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;
import io.modelcontextprotocol.spec.McpClientTransport;
import io.modelcontextprotocol.spec.McpSchema.*;

public class LegacyDemo {
    static final Tool TOOL = Tool.builder(Orders.NAME, Orders.SCHEMA)
        .description("按订单号查询发货状态").build();

    static CallToolResult lookup(CallToolRequest request) {
        String status = Orders.status(request.arguments());
        return CallToolResult.builder()
            .isError(status == null)
            .addTextContent(status == null ? "ORDER_NOT_FOUND" : status)
            .build();
    }

    static void query(McpClientTransport transport) {
        var client = McpClient.sync(transport).build();
        try {
            var init = client.initialize();
            System.out.println("protocol=" + init.protocolVersion());
            if (init.capabilities().tools() == null) {
                throw new IllegalStateException("对端没有声明工具能力");
            }
            System.out.println("tools=" + client.listTools().tools()
                .stream().map(Tool::name).toList());

            for (String id : new String[] {"A100", "A404"}) {
                var request = CallToolRequest.builder(Orders.NAME)
                    .arguments(Map.of("orderId", id)).build();
                var result = client.callTool(request);
                String text = ((TextContent) result.content().get(0)).text();
                System.out.println(id + " -> " + text + ", error=" + result.isError());
            }
        } finally {
            client.closeGracefully();
        }
    }

    static ServerParameters child(Class<?> mainClass) {
        String java = ProcessHandle.current().info().command().orElseThrow();
        return ServerParameters.builder(java)
            .args("-cp", System.getProperty("java.class.path"), mainClass.getName(), "serve")
            .build();
    }

    public static void main(String[] args) {
        var mapper = McpJsonDefaults.getMapper();
        if (args.length > 0 && args[0].equals("serve")) {
            var provider = new StdioServerTransportProvider(mapper);
            McpServer.sync(provider).serverInfo("order-local", "1.0.0")
                .toolCall(TOOL, (exchange, request) -> lookup(request))
                .build();
            return;
        }
        query(new StdioClientTransport(child(LegacyDemo.class), mapper));
    }
}
```

在示例工程根目录执行。后续添加新文件时重新执行第一行即可编译。Windows 的 classpath 分隔符是分号，macOS 和 Linux 把引号内的分号换成冒号。

```shell
mvn compile dependency:copy-dependencies -DincludeScope=runtime
java -cp "target/classes;target/dependency/*" LegacyDemo
```

预期业务输出如下。日志框架的提示可能同时出现在标准错误流。

```text
protocol=2025-11-25
tools=[lookup_order]
A100 -> SHIPPED, error=false
A404 -> ORDER_NOT_FOUND, error=true
```

第一次启动没有参数，走客户端分支。`child` 把当前 Java 可执行文件、classpath、类名和 `serve` 分别交给 `ProcessBuilder`。客户端建立连接时启动子进程，第二个 JVM 带着 `serve` 再次进入 `main`，只走服务端分支。没有端口，也不用在另一个终端手动启动服务。

子进程的 `stdin` 接收请求，`stdout` 一行写一条 JSON-RPC 消息。**把服务端日志写到 `stderr`，连启动横幅也别写到 `stdout`。** 这里能在 `query` 里打印，是因为它运行在父进程。Legacy 的 provider 在安装会话工厂时就开始后台读写，不能在 `build()` 后立即关闭服务端，也不能在主线程再抢读 `System.in`。

本例约定工具只返回一个文本块，才直接取第一个 `TextContent`。通用宿主要遍历 `content` 并按类型处理。若业务代码需要按状态分支，建议另外返回 `structuredContent` 并约定 `outputSchema`，避免从自然语言里提取状态码。

### 一次调用在两端发生了什么

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as Legacy 服务端
    participant O as Orders
    C->>S: initialize（版本、客户端能力）
    S-->>C: InitializeResult（协商版本、服务端能力）
    C->>S: notifications/initialized
    C->>S: tools/list
    S-->>C: lookup_order 及其输入约束
    C->>S: tools/call，orderId=A100
    S->>O: 校验通过后调用 status
    O-->>S: SHIPPED
    S-->>C: result.content，isError=false
```

这张图只画了第一次查单。`build()` 只完成客户端装配，显式 `initialize()` 方便单独诊断握手。即使省略它，第一次业务调用也会经过 `LifecycleInitializer`。手动启用工具输出 Schema 缓存且对端声明工具能力时，初始化钩子还会读第一页工具。

`Tool` 描述能力，`toolCall` 把描述和 Java 函数绑定。真正发给服务端的调用可以简化成下面这条消息。`id` 用来关联响应，`params.name` 决定找哪个处理器，`arguments.orderId` 才是订单系统读取的业务值。

```json
{"jsonrpc":"2.0","id":"r1","method":"tools/call","params":{"name":"lookup_order","arguments":{"orderId":"A100"}}}
```

## 三、从桌面搬到客服工作台，服务端要保留什么？

现在把订单工具部署成 HTTP 服务。先做一个实验，**保持 `LegacyDemo.query` 完全不变**，依次给它三种服务端。观察客户端能否查到相同的订单，再看握手和连接有什么不同。

### Loopback.java 负责启动和关闭 HTTP 容器

下面的辅助类只为本地演示服务。Tomcat 绑定回环地址和临时端口，启动后把实际地址传给客户端，调用结束就关停。已有 Servlet 容器的项目只需注册同一个 Servlet 实例、映射路径，并按需开启异步支持。

```java
import java.io.File;
import java.util.function.Consumer;
import jakarta.servlet.http.HttpServlet;
import org.apache.catalina.startup.Tomcat;

final class Loopback {
    static void run(HttpServlet servlet, Consumer<String> client, String... paths)
            throws Exception {
        var tomcat = new Tomcat();
        String base = new File("target").getAbsolutePath();
        tomcat.setBaseDir(base);
        tomcat.setPort(0);
        var connector = tomcat.getConnector();
        connector.setProperty("address", "127.0.0.1");
        var context = tomcat.addContext("", base);
        Tomcat.addServlet(context, "mcp", servlet).setAsyncSupported(true);
        for (String path : paths) {
            context.addServletMappingDecoded(path, "mcp");
        }
        tomcat.start();
        try {
            client.accept("http://127.0.0.1:" + connector.getLocalPort());
        } finally {
            tomcat.stop();
            tomcat.destroy();
        }
    }
}
```

### LegacyHttp.java 三组真实 HTTP 调用

```java
import io.modelcontextprotocol.client.transport.HttpClientSseClientTransport;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.transport.*;
import reactor.core.publisher.Mono;

public class LegacyHttp {
    static void query(String base) {
        var http = HttpClientStreamableHttpTransport.builder(base)
            .endpoint("/mcp").build();
        LegacyDemo.query(http);
    }

    static void stateful() throws Exception {
        var servlet = HttpServletStreamableServerTransportProvider.builder()
            .mcpEndpoint("/mcp").sessionSweepInterval(null).build();
        McpServer.async(servlet).serverInfo("order-session", "1.0.0")
            .toolCall(LegacyDemo.TOOL, (exchange, request) ->
                Mono.fromSupplier(() -> LegacyDemo.lookup(request)))
            .build();
        Loopback.run(servlet, LegacyHttp::query, "/mcp");
    }

    static void stateless() throws Exception {
        var servlet = HttpServletStatelessServerTransport.builder()
            .messageEndpoint("/mcp").build();
        McpServer.sync(servlet).serverInfo("order-query", "1.0.0")
            .toolCall(LegacyDemo.TOOL, (context, request) -> LegacyDemo.lookup(request))
            .build();
        Loopback.run(servlet, LegacyHttp::query, "/mcp");
    }

    static void oldSse() throws Exception {
        var servlet = HttpServletSseServerTransportProvider.builder()
            .sseEndpoint("/sse").messageEndpoint("/messages").build();
        McpServer.sync(servlet).serverInfo("order-compat", "1.0.0")
            .toolCall(LegacyDemo.TOOL, (exchange, request) -> LegacyDemo.lookup(request))
            .build();
        Loopback.run(servlet, base -> LegacyDemo.query(
            HttpClientSseClientTransport.builder(base).sseEndpoint("/sse").build()),
            "/sse", "/messages");
    }

    public static void main(String[] args) throws Exception {
        stateful();
        stateless();
        oldSse();
    }
}
```

```shell
mvn compile dependency:copy-dependencies -DincludeScope=runtime
java -cp "target/classes;target/dependency/*" LegacyHttp
```

忽略容器日志，三组结果应该都包含 `A100 -> SHIPPED` 和 `A404 -> ORDER_NOT_FOUND`。前两组协商到 `2025-11-25`，第三组是 `2024-11-05`。旧 SSE 两个类都有 `@Deprecated`，编译提示符合预期。

本地实验只跑两次查询，`sessionSweepInterval(null)` 关闭了周期性会话扫描。在这份快照上，默认配置下 Tomcat 停止后仍观察到扫描线程使演示 JVM 保持运行。长期服务需要回收失联会话，别直接照搬这项设置。

如果订单服务已经部署，只需保留客户端入口。例如目标地址是 `https://orders.example.com/mcp`，公开的工具与本例相同时，可以直接调用 `LegacyHttp.query("https://orders.example.com")`。若目标路径不同，修改 `endpoint` 即可。示例没有配置认证，真实服务还需按其要求处理身份凭证。

### 场景 A　坐席要等订单变更通知

假设客服打开订单后，需要看到物流状态自动刷新。Legacy 有状态 HTTP 可以让同一个会话先订阅资源，之后再接收更新通知。上面只注册了查询工具，第五节再看订阅需要补什么。

- 客户端 `POST /mcp` 完成初始化，服务端生成会话 ID，放进 `Mcp-Session-Id` 响应头。
- 后续 POST 带上这个 ID。`tools/call` 可以用这一条请求对应的事件流返回进度、反向请求和最终响应。客户端还可以用 GET 打开独立的监听流。
- 关闭时，持有会话 ID 的客户端可以通过 DELETE 请求结束会话。当前 Servlet 允许配置禁用 DELETE。

`HttpServletStreamableServerTransportProvider` 用实例内的 `ConcurrentHashMap` 保存会话。若初始化打到实例 A，下一次请求随机打到 B，B 就可能找不到这个 ID。部署时要让同一会话回到持有它的实例，或者重新评估业务是否真的需要会话。请求成功过一次，不能证明负载均衡配置正确。

### 场景 B　每次只查一个订单，下一次请求可以换实例

这里最值得读的是 `stateless()` 里的第一个回调参数。Java 根据传入的 transport 类型选择 `McpServer.sync` 的重载。

| 服务端 | 构建结果 | 工具回调的第一个参数 |
| --- | --- | --- |
| Legacy 有状态同步 | `McpSyncServer` | `McpSyncServerExchange` |
| Legacy 有状态异步 | `McpAsyncServer` | `McpAsyncServerExchange` |
| Legacy 无状态同步 | `McpStatelessSyncServer` | `McpTransportContext` |
| Legacy 无状态异步 | `McpStatelessAsyncServer` | `McpTransportContext` |

有状态的 `exchange` 可以在对端支持时请求补充输入或调用客户端模型。无状态的 `context` 用于读取本次传输携带的上下文，没有指向某个长期在线客户端的反向通道。鉴权完成后，可以通过 Servlet builder 的 `contextExtractor` 把已确认的用户标识放进上下文。

**Legacy 无状态服务仍处理 `initialize` 和 `notifications/initialized`。** 它不保存 HTTP 会话，也不提供独立的 GET 监听流。客户端尝试 GET 收到 405 时，这份 Streamable HTTP 客户端会继续按请求响应模式工作。排障时要同时看请求方法和 POST 是否成功。

### 场景 C　兼容旧版桌面客户端

旧 SSE 的第一条 GET 有特殊任务。客户端要先等服务端告诉它去哪里提交消息。一次交互的路径大致如下，`abc` 是示例会话 ID。

```text
客户端  → GET  /sse
服务端  → event: endpoint
          data: /messages?sessionId=abc
客户端  → POST /messages?sessionId=abc     携带 initialize 等消息
服务端  → 在最初的 /sse 连接上发回 JSON-RPC 消息
```

如果 GET 成功而初始化卡住，先检查 `endpoint` 事件里公布的地址，再看代理是否也转发了 `/messages` 以及查询参数。示例把两条路径映射到**同一个** Servlet，让它们共享会话表。迁移时可以保留这组旧路径，为支持 Streamable HTTP 的调用方另开单端点。

## 四、两端都支持 Modern 时，重写协议适配层

新工作台有两个要求。一是根据当前租户返回可用工具，二是查物流比较慢时先给出进度。Modern 的 `McpServer` 可以把目录查询交给应用实现，每次调用都收到独立的 `McpRequestContext`。客户端也可以把某次调用的进度直接绑定到当前界面。

### ModernDemo.java 用同一个工具仓库服务两种传输

下面仍用单租户数据，先验证目录查询、进度和最终结果。`list` 决定展示哪些工具，`find` 按名称查可执行对象。两处都能拿到 `ctx`，这正是后面按用户区分目录的位置。

```java
import java.util.List;
import java.util.Map;
import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.modern.McpSchema.*;
import io.modelcontextprotocol.modern.client.McpClient;
import io.modelcontextprotocol.modern.client.transport.HttpClientMcpTransport;
import io.modelcontextprotocol.modern.client.transport.StdioMcpClientTransport;
import io.modelcontextprotocol.modern.server.McpRequestContext;
import io.modelcontextprotocol.modern.server.McpServer;
import io.modelcontextprotocol.modern.server.McpSyncResponse;
import io.modelcontextprotocol.modern.server.feature.*;
import io.modelcontextprotocol.modern.server.transport.HttpServletMcpTransport;
import io.modelcontextprotocol.modern.server.transport.StdioMcpTransport;
import reactor.core.publisher.Mono;

public class ModernDemo implements McpSyncToolRepository {
    private final McpSyncTool lookup = McpSyncTool.of(
        Tool.builder(Orders.NAME, Orders.SCHEMA).description("按订单号查询发货状态").build(),
        (ctx, request) -> McpSyncResponse.streaming(notifier -> {
            notifier.progress(1.0, 2.0, "checking");
            String status = Orders.status(request.arguments());
            String text = status == null ? "ORDER_NOT_FOUND" : status;
            return CallToolResult.builder().isError(status == null)
                .addContent(TextContent.builder(text).build()).build();
        }));

    @Override
    public ToolsPage list(McpRequestContext ctx, String cursor) {
        return ToolsPage.of(List.of(lookup.definition()));
    }

    @Override
    public McpSyncTool find(McpRequestContext ctx, String name) {
        return Orders.NAME.equals(name) ? lookup : null;
    }

    static McpServer server() {
        return McpServer.builder()
            .serverInfo(Implementation.builder("order-modern", "1.0.0").build())
            .feature(ToolsFeature.ofSync(new ModernDemo()))
            .build();
    }

    static void print(CallToolResult result) {
        var text = (TextContent) result.content().get(0);
        System.out.println(result.resultType() + " -> " + text.text()
            + ", error=" + result.isError());
    }

    static void local() {
        var params = LegacyDemo.child(ModernDemo.class);
        try (var transport = StdioMcpClientTransport.builder(params).start()) {
            var client = McpClient.sync(transport).build();
            var result = client.tool(Orders.NAME)
                .arguments(Map.of("orderId", "A100"))
                .progress(p -> System.out.println("stdio: " + p.message()))
                .call();
            print(result);
        }
    }

    static void remote(String base) {
        var transport = HttpClientMcpTransport.builder(base + "/mcp").build();
        var client = McpClient.async(transport).build();
        client.tool(Orders.NAME)
            .arguments(Map.of("orderId", "A100"))
            .progress(p -> Mono.fromRunnable(() -> System.out.println("http: " + p.message())))
            .call()
            .doOnNext(ModernDemo::print)
            .block();
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("serve")) {
            new StdioMcpTransport(server(), McpJsonDefaults.getMapper()).start().block();
            return;
        }
        local();
        var servlet = HttpServletMcpTransport.builder(server()).endpoint("/mcp").build();
        Loopback.run(servlet, ModernDemo::remote, "/mcp");
    }
}
```

```shell
mvn compile dependency:copy-dependencies -DincludeScope=runtime
java -cp "target/classes;target/dependency/*" ModernDemo
```

预期先看到本地子进程发来的进度，再看到 HTTP 的进度。每次调用都只有一个最终工具结果。

```text
stdio: checking
complete -> SHIPPED, error=false
http: checking
complete -> SHIPPED, error=false
```

`LegacyDemo.child` 只创建进程参数，返回的对象不含 Legacy 会话。Modern 本地客户端由 `start()` 拉起进程，所有者用 try-with-resources 关闭传输。服务端这里的 `start().block()` 用于等待读取结束，和第二节中 Legacy provider 的启动方式不同。

HTTP 客户端传入的是**完整端点 URL**。Servlet 接收 POST，普通结果可以用 `McpSyncResponse.result(...)` 直接返回 JSON。本例主动选择 `streaming`，先发进度，再发送结果，同一条 POST 响应可以承载这两条消息。真实的快速查询通常一次返回即可。

### 省去握手，为什么首次调用还可能发出两次 POST？

Modern 通过 `params._meta` 逐请求携带版本和客户端能力。以下是一条简化的 `tools/call` 请求体，省略了进度令牌等可选字段。

```json
{
  "jsonrpc": "2.0",
  "id": "r2",
  "method": "tools/call",
  "params": {
    "name": "lookup_order",
    "arguments": {"orderId": "A100"},
    "_meta": {
      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
      "io.modelcontextprotocol/clientCapabilities": {}
    }
  }
}
```

Modern HTTP 传输还会发送 `Mcp-Method: tools/call`、`Mcp-Name: lookup_order` 和 `MCP-Protocol-Version: 2026-07-28`。Servlet 会检查头和正文是否一致。普通 HTTP 客户端只复制上面的 JSON，可能在进入工具之前就收到 `-32020`。

还有一个容易漏掉的细节。工具可以通过 `x-mcp-header` 声明某些参数也要作为 HTTP 头发送。按名称调用时，HTTP 客户端要先知道工具定义。目录里没有可用定义时，它会先发 `tools/list`，然后才发 `tools/call`。如果手里已经有对应的 `Tool`，可直接传给 `client.tool(tool)`。stdio 无需处理 HTTP 参数头。

| 想做的事 | Legacy 同步客户端 | Modern 同步客户端 |
| --- | --- | --- |
| 查看服务能力 | `initialize().capabilities()` | `discover().capabilities()`，按需查询 |
| 获取全部工具 | `listTools()` | `listTools().list()` |
| 按游标取一页 | `listTools(cursor)` | `tools().cursor(cursor).list()` |
| 调用工具 | `callTool(request)` | `tool(name).arguments(args).call()` |
| 读取资源 | `readResource(request)` | `resource(uri).read()` |
| 获取提示词 | `getPrompt(request)` | `prompt(name).arguments(args).get()` |

Modern 的请求配置是不可变的。`var spec = client.tool(name)` 之后单独写 `spec.arguments(args)` 会丢掉返回的新配置。使用链式调用，或者保存返回值。

### 多租户要同时管目录、调用和数据

假设普通坐席只能查订单，主管还可以退款。把以下三个判断放到对应的代码位置。

1. `list(ctx, cursor)` 根据已认证的身份，只列出此人可见的定义。示例只有一个工具，所以一页就结束。
2. `find(ctx, name)` 按同一身份重新判断工具是否可执行。实际调用可能直接携带工具名，不能假设调用方刚刚列过目录。
3. 工具真正访问订单时，再校验该订单是否属于当前租户。能调用 `lookup_order` 并不意味着能看所有订单。

HTTP 应用可以按身份创建 Modern 客户端，共享底层 transport。这样能复用连接，同时隔开各客户端保留的工具目录和发现结果。服务端从已完成认证的请求提取身份，别把模型传来的 `tenantId` 直接当成凭证。Legacy 的 `addToolFilter` 同样只影响 `tools/list`，不能代替调用时的授权。

## 五、把订单查询接进真实的客服流程

客服查完状态，通常还要回答“明天能到吗？”只给模型一个 `SHIPPED`，它没有依据推断到货时间。这里可以把三个职责分开。

| 客服需要什么 | 对应能力 | 调用方实际拿到什么 |
| --- | --- | --- |
| 查 A100 此刻是否发货 | Tool，`tools/call` | 本次查询结果，可能有业务错误 |
| 读取公司对预计送达时间的说明 | Resource，`resources/read` | 指定 URI 对应的文本或二进制内容 |
| 同一规则下按地区查文档 | Resource Template，`resources/templates/list` | URI 模板，如 `policy://shipping/{region}`，填好地区后再读实际 URI |
| 按客服规范组织回复 | Prompt，`prompts/get` | 一组有角色的消息，由宿主决定如何交给模型 |
| 输入地区时提示可选值 | Completion，`completion/complete` | 提示词参数或资源模板参数的候选值 |

### SupportDemo.java 读一条规则，取一份提示词

这次使用 Legacy 无状态同步服务端和异步客户端。服务端提供一条配送规则和一个回复模板，客户端把订单状态填入模板。为了看清边界，程序停在打印准备交给模型的两段内容。

```java
import java.util.List;
import java.util.Map;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpStatelessServerFeatures.*;
import io.modelcontextprotocol.server.transport.HttpServletStatelessServerTransport;
import io.modelcontextprotocol.spec.McpSchema.*;

public class SupportDemo {
    static final String URI = "policy://shipping/eta";

    public static void main(String[] args) throws Exception {
        var rule = new SyncResourceSpecification(
            Resource.builder(URI, "配送说明").mimeType("text/plain").build(),
            (ctx, req) -> ReadResourceResult.builder(List.of(
                TextResourceContents.builder(req.uri(), "无物流预计时间时，不承诺送达日期。")
                    .mimeType("text/plain").build())).build());

        var reply = new SyncPromptSpecification(
            Prompt.builder("shipping_reply")
                .arguments(List.of(PromptArgument.builder("status").required(true).build()))
                .build(),
            (ctx, req) -> {
                String line = "订单状态为 " + req.arguments().get("status") + "，请依据配送说明回复。";
                var message = PromptMessage.builder(Role.USER, TextContent.builder(line).build()).build();
                return GetPromptResult.builder(List.of(message)).build();
            });

        var servlet = HttpServletStatelessServerTransport.builder().messageEndpoint("/mcp").build();
        McpServer.sync(servlet).serverInfo("support", "1.0.0")
            .toolCall(LegacyDemo.TOOL, (ctx, req) -> LegacyDemo.lookup(req))
            .resources(rule).prompts(reply).build();
        Loopback.run(servlet, SupportDemo::prepare, "/mcp");
    }

    static void prepare(String base) {
        var http = HttpClientStreamableHttpTransport.builder(base).endpoint("/mcp").build();
        var client = McpClient.async(http).build();
        try {
            var order = CallToolRequest.builder(Orders.NAME)
                .arguments(Map.of("orderId", "A100")).build();
            client.callTool(order).flatMap(result -> {
                var status = ((TextContent) result.content().get(0)).text();
                if (Boolean.TRUE.equals(result.isError())) {
                    throw new IllegalStateException(status);
                }
                return client.getPrompt(GetPromptRequest.builder("shipping_reply")
                    .arguments(Map.of("status", status)).build());
            }).zipWith(client.readResource(ReadResourceRequest.builder(URI).build()))
              .doOnNext(pair -> {
                  var rule = (TextResourceContents) pair.getT2().contents().get(0);
                  var prompt = (TextContent) pair.getT1().messages().get(0).content();
                  System.out.println(rule.text());
                  System.out.println(prompt.text());
              }).block();
        } finally {
            client.closeGracefully().block();
        }
    }
}
```

```shell
mvn compile dependency:copy-dependencies -DincludeScope=runtime
java -cp "target/classes;target/dependency/*" SupportDemo
```

```text
无物流预计时间时，不承诺送达日期。
订单状态为 SHIPPED，请依据配送说明回复。
```

查单和读规则没有先后依赖，可以用 `zipWith` 组合。模板需要订单状态，所以放在 `flatMap` 里。两条链即使同时首次使用客户端，也会共享同一轮初始化。

这时宿主才有足够信息生成一句有依据的回答，例如“订单 A100 已发货，目前还没有预计送达时间。”程序并没有调用大模型。把 `getPrompt` 当成模型推理接口，就会误以为 SDK 少返回了一段答案。

### 订单变化时，主动推送还是重新查询？

如果客服只在打开详情时查看一次，直接查工具最简单。只有页面需要持续刷新时，才值得让服务把 `order://orders/A100` 暴露成可读取的资源并监听变化。前面的 `lookup_order` 工具不会自动变成可订阅资源。

- **Legacy 有状态**。服务端注册资源，显式声明 `ServerCapabilities.builder().resources(true, false).build()`。第一个开关是订阅，第二个是资源列表变更。若同一服务还要提供工具，记得在同一个能力 builder 上加 `.tools(false)`，其中 `false` 只关闭工具列表变更通知。客户端注册 `resourcesUpdateConsumer`，再调用 `subscribeResource`。订单变化后服务端调用 `notifyResourcesUpdated`，SDK 根据 URI 找到订阅会话。该 Java 客户端会重新读取资源，把新内容传给回调。离开页面时用 `unsubscribeResource` 取消。
- **Modern**。服务端用 `.subscriptions(feed)` 接入变更源，例如 `McpChangeFeed`。异步客户端订阅 `client.listen().resourceUpdates(uri).events()`，先检查 `Subscribed` 事件确认服务端接受了哪些条件，再按更新事件重读数据。取消订阅会关闭这条流。内存中的 `McpChangeFeed` 在无人监听时丢弃变更，断线重连后应重新读取当前状态。
- **Legacy 无状态**。本文用的 Servlet 没有持续监听通道。仍想保留这套传输时，可以在用户刷新或重新打开页面时查询。

进度和订阅也要分开看。进度回答“刚发起的这次查询执行到哪儿了”，跟随本次请求结束。订阅回答“查询结束以后，这张订单有没有新变化”，需要单独管理其生命周期。

## 六、查单时还要追问用户，两代协议怎么做？

假设 A100 被拆成两个包裹。工具查完订单才发现用户需要选择一个包裹。这类信息适合在执行中再问。订单号本身已经是必填项，不能指望传空字符串进入处理器后再追问，输入校验会先结束调用。

### Legacy 在原调用期间发起反向请求

支持表单的客户端在构建时用 `.elicitation(handler)` 注册回调。工具处理器通过 `exchange.getClientCapabilities()` 了解对端能力，并在支持时调用 `exchange.createElicitation(...)`。客户端显示选项，把接受、拒绝或取消的结果发回服务端，原工具处理器再决定如何结束本次调用。若第一步已选了 Legacy 无状态 HTTP，可以让宿主先查包裹列表、在界面收集选择，再携带包裹号发起下一次独立查询。

同一个机制也解释了为什么某些服务必须保留有状态连接。

| 需要客户端协作的事 | 服务端入口 | 客户端配置或处理方式 |
| --- | --- | --- |
| 选择包裹、补充退货原因 | `exchange.createElicitation(...)` | `elicitation(...)` 接收表单，`urlElicitation(...)` 处理外部页面引导 |
| 借用宿主的模型生成摘要 | `exchange.createMessage(...)` | `sampling(...)` 接收请求，宿主决定是否以及如何调用模型 |
| 了解桌面工作区有哪些根目录 | `exchange.listRoots()` | `roots(...)` 提供目录范围，实际文件访问仍由应用控制 |
| 跟踪长任务进度 | `exchange.progressNotification(...)` | 请求设置 `progressToken`，通过 `progressConsumer(...)` 按令牌关联 |
| 接收服务端发出的协议日志 | `exchange.loggingNotification(...)` | `loggingConsumer(...)`，按需要设置日志级别 |

表中最后两项是通知，不等待客户端返回业务答案。能否使用某一项要看协商的版本、能力和已注册的处理器。这份源码已将 Sampling、Roots 和协议日志的相关入口标记为弃用，当前 Modern Java 客户端也不提供这些对应能力。依赖它们的老应用要先评估替代流程。

### Modern 用下一轮请求带回答案

```mermaid
sequenceDiagram
    participant U as 用户
    participant C as Modern 客户端
    participant S as 订单服务
    C->>S: tools/call，查询 A100 的物流
    S-->>C: input_required，询问包裹并返回 requestState
    C->>U: 选择包裹 P1 或 P2
    U-->>C: P2
    C->>S: tools/call，原参数 + inputResponses + requestState
    S-->>C: complete，返回 P2 的物流信息
```

服务端用 `InputRequiredResult.builder().elicit(...)` 描述问题。客户端注册 `formElicitation(...)` 后，`call()` 可以代为推进多轮交互。希望由 UI 自己控制下一步的应用可以用 `callOnce()`，检查返回类型，再用 `inputResponses(...)` 和 `requestState(...)` 带回答案和状态。

这里有三个业务后果。

- **处理器会再次执行。** 每轮要从请求中恢复进度。用户拒绝或取消时给出明确结果，避免反复询问。若工具要提交退货申请，应在必要信息齐全并完成确认后执行写入。
- **上一轮的所有答案不会自动累加。** SDK 保留原始业务参数，替换本轮 `inputResponses` 和 `requestState`。后续还需要的信息由服务端明确保留。
- **跨实例仍有部署条件。** 默认的 `HmacRequestStateCodec` 在没有显式配置时生成随机密钥。如果 A 发出的状态要由 B 继续处理，各实例需要一致的状态保护配置。状态带有完整性校验，内容仍可能被客户端看到，避免放入敏感数据。

## 七、同步和异步分别用在哪里？

回到本文的四个程序。`LegacyHttp.stateful` 是同步客户端调用异步服务端，`SupportDemo` 刚好相反。`ModernDemo` 同时用到了同步与异步客户端，服务端工具始终是同一个同步实现。**两端可以独立选择编程模型。**

| 现有应用 | 建议入口 | 要留意的行为 |
| --- | --- | --- |
| 命令行、批处理、传统阻塞式 Java 服务 | `McpClient.sync` | 当前调用线程等待结果，避免占住事件循环 |
| 现有业务已使用 Reactor，需组合多个服务结果 | `McpClient.async` | 把 `Mono` 或 `Flux` 返回给上层。本文在命令行边界 `block()`，Web 请求链中由框架订阅 |
| Legacy 服务端已有同步业务方法 | `McpServer.sync` | 默认把主要同步回调放到 `boundedElastic`，多个请求仍可能并发执行 |
| Legacy 服务端下游已返回 `Mono` | `McpServer.async` | 直接组合异步调用。`Mono.fromSupplier` 只推迟执行，不会自动把阻塞的 JDBC 调用挪到别的线程 |
| Modern 服务端同时有传统查询和响应式数据源 | `McpServer.builder` 配合 `ToolsFeature.ofSync` 或 `ofAsync` 等 | 各类仓库选择适合自身的接口，HTTP 普通请求的同步回调与 stdio 的调度方式不同 |

尤其要注意从 Servlet 迁移过来的 `ThreadLocal`。Modern Servlet 普通请求通过 `handleBlocking` 进入同步适配器，同步仓库可以运行在容器请求线程。Modern stdio 会把分发交给后台调度器，`subscriptions/listen` 也单走异步路径。不要用某条路径上能读到的线程变量推断其他路径。需要传递用户身份时，显式使用传输上下文。

### 连接应该活多久？

- 桌面助手启动一个由自己使用的子进程，可以在整个工作区生命周期内复用它。Legacy 客户端关闭时会连带关闭自己的 transport。同步 `closeGracefully()` 返回是否在限定时间内完成，异步版本返回需要执行的 `Mono<Void>`。
- 在线工作台使用 Legacy 有状态连接时，要把会话和实际使用它的身份对应起来。每次点击都重新建客户端，会重复握手并丢掉原会话的订阅。
- Modern 客户端本身无需关闭。能关闭的传输由创建方管理，尤其是 `StdioMcpClientTransport`。本例的 `HttpClientMcpTransport` 没有公开 `close()` 方法。长期服务要明确谁负责关闭监听流和 Servlet 容器。
- Modern Servlet 的 `closeGracefully()` 会联动关闭它持有的 `McpServer`。若在 Modern stdio 上提供订阅并希望正常结束监听，先调用 `server.closeGracefully()`，再关闭传输。

## 八、排查时，先确定失败发生在哪一层

把 `LegacyDemo` 里的订单号或工具名换一下，就能复现前三项。最后一项需要让服务变慢或中断连接。

| 实验 | 客户端观察结果 | 如何处理 |
| --- | --- | --- |
| `orderId="A404"` | `isError=true`，文本为 `ORDER_NOT_FOUND` | 查过数据，提示用户核对订单号 |
| `orderId=""` | 默认输入校验返回 `isError=true`，包含校验说明 | 参数不符合 `minLength`，业务方法没有执行，修正输入 |
| Legacy stdio 把调用名改为 `missing` | 抛出 `McpError`，JSON-RPC 错误码 `-32602` | 查服务地址、工具名、注册和目录版本，不能只判断 `isError` |
| 已发出请求，结果返回前超时或断线 | 可能只有本地异常，Modern 在响应可能丢失时有 `McpResponseLostException` | 先判断能否重复执行。查订单通常可重查，提交退款应先按业务单号核对处理结果 |

`isError` 没有告诉你失败发生在校验阶段还是业务阶段，两者都可能通过正常的 JSON-RPC `result` 返回。相反，`response.error` 属于协议错误。还有一些失败根本收不到响应。把三种情况都做成“重试三次”，对参数错误没有帮助，对写操作还可能造成重复提交。

**超时也要看范围。** Legacy 的 `initializationTimeout` 覆盖握手及初始化后置工作，`requestTimeout` 限制单次 RPC，默认各 20 秒。Modern 默认 `roundTimeout` 是 20 秒，限制单轮交换，`callTimeout` 限制整个调用，默认未设置。需要人工选择包裹时，要把等待用户的时间算进总预算。一次本地超时并不能证明远端业务已经停止。

### 从症状定位配置

| 症状 | 优先检查 |
| --- | --- |
| 子进程启动后立刻断开 | 子进程的 classpath 是否完整，启动横幅或日志是否混入 `stdout`，再看 `stderr` |
| 两端都叫 `McpClient`，示例却无法编译 | 检查 `modern` 包名、`McpSchema` 来源以及服务端 transport 对应的 builder 重载 |
| 终端能调用，浏览器发请求却得到 403 | 检查实际 `Origin` 和 HTTP 头校验配置。此快照的 Modern Servlet 默认拒绝带非空 Origin 的请求，三种 Legacy Servlet 默认的头校验器为 `NOOP`。二者都不能代替用户鉴权 |
| Modern HTTP 返回 400 并带 `-32020` | 核对代理是否转发 `Mcp-Method`、`Mcp-Name`、`MCP-Protocol-Version`，以及工具声明的参数头 |
| 第一次调用成功，扩容后偶发找不到会话 | 对照首个响应和后续请求里的 `Mcp-Session-Id`，确认是否命中同一实例 |
| 能连上旧 SSE，却发不出请求 | 检查 `endpoint` 事件中返回的 POST 地址及其路径前缀 |
| 重连成功，界面仍少一次更新 | 按当前 URI 重新读取。Legacy 默认 `McpStreamableServerSession.replay` 返回空流，发送 `Last-Event-ID` 不保证补齐历史 |

## 九、沿着这几个入口继续读源码

在仓库里按类名查找即可。业务实现主要在 `mcp-core/src/main/java/io/modelcontextprotocol/`，跨模块集成场景集中在 `mcp-test`。下表是继续阅读的入口。

| 想弄清的问题 | 关键实现 | 可对照的测试 |
| --- | --- | --- |
| 同步调用怎样发出请求并匹配响应 | `client/McpSyncClient` → `McpAsyncClient` → `spec/McpClientSession` | `McpClientSessionTests` |
| 会话 ID 在哪里生成，GET 和 POST 各做什么 | `HttpServletStreamableServerTransportProvider`、`McpStreamableServerSession` | `HttpServletStreamableIntegrationTests` |
| 为什么无状态 HTTP 仍能握手 | `McpStatelessAsyncServer`、`DefaultMcpStatelessServerHandler` | `HttpServletStatelessSharedIntegrationTests` |
| 哪个客户端会收到资源更新 | `McpAsyncServer.notifyResourcesUpdated`、`McpAsyncClient` | `ResourceSubscriptionTests` |
| 按名称调工具为何先读取目录 | `modern/client/ToolCatalog`、`ClientRequestFactory` | `McpAsyncClientToolCatalogTests` |
| 多轮输入如何恢复 | `modern/client/MultiRoundTripRequest`、`modern/server/McpServer` | `MultiRoundTripRequestTests`、`McpServerMrtrTests` |
| Servlet 同步回调在哪个线程执行 | `modern/server/transport/HttpServletMcpTransport`、`SyncAdapters` | `HttpServletMcpTransportThreadLocalIntegrationTests` |

需要看独立的客户端和服务端如何装配，还可以读 `conformance-tests` 下的 `client-jdk-http-client`、`server-servlet`、`client-modern` 和 `server-servlet-modern`。仓库里的 Spring 客户端示例位于 `client-spring-http-client`，Spring Boot Starter、WebMVC 和 WebFlux 的集成由 Spring AI 提供。

最后回到那张订单。桌面助手自己拉起程序就选 stdio。工作台只查一次，能用无状态 HTTP 就不必长期保留会话。工作台还要接收变化，就确认对端支持的是 Legacy 会话订阅还是 Modern 监听流。至于老客户端，坚持等 `endpoint` 事件的那一个，给它保留旧 SSE 入口，直到它也能改用新的通信流程。

做完这些选择，真正决定 A100 是否已发货的，仍然只有 `Orders.status`。把这个方法留在业务层，下一次更换客户端或传输时，订单规则就可以保持不变。
