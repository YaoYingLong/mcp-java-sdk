/*
 * Copyright 2024-2026 the original author or authors.
 */

package io.modelcontextprotocol.client.transport;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import io.modelcontextprotocol.client.McpAsyncClient;
import io.modelcontextprotocol.client.transport.customizer.DelegatingMcpAsyncHttpClientRequestCustomizer;
import io.modelcontextprotocol.client.transport.customizer.McpAsyncHttpClientRequestCustomizer;
import io.modelcontextprotocol.client.transport.customizer.McpHttpClientAuthorizationErrorHandler;
import io.modelcontextprotocol.client.transport.customizer.McpHttpClientTransportAuthorizationErrorHandler;
import io.modelcontextprotocol.client.transport.customizer.McpSyncHttpClientRequestCustomizer;
import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.TypeRef;
import io.modelcontextprotocol.spec.ClosedMcpTransportSession;
import io.modelcontextprotocol.spec.DefaultMcpTransportSession;
import io.modelcontextprotocol.spec.DefaultMcpTransportStream;
import io.modelcontextprotocol.spec.HttpHeaders;
import io.modelcontextprotocol.spec.McpClientTransport;
import io.modelcontextprotocol.spec.McpSchema;
import io.modelcontextprotocol.spec.McpTransportException;
import io.modelcontextprotocol.spec.McpTransportSession;
import io.modelcontextprotocol.spec.McpTransportSessionClosedException;
import io.modelcontextprotocol.spec.McpTransportSessionNotFoundException;
import io.modelcontextprotocol.spec.McpTransportStream;
import io.modelcontextprotocol.spec.ProtocolVersions;
import io.modelcontextprotocol.util.Assert;
import io.modelcontextprotocol.util.Utils;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.function.Tuple2;
import reactor.util.function.Tuples;
import reactor.util.retry.Retry;

/**
 * An implementation of the Streamable HTTP protocol as defined by the
 * <code>2025-03-26</code> version of the MCP specification.
 *
 * <p>
 * The transport is capable of resumability and reconnects. It reacts to transport-level
 * session invalidation and will propagate {@link McpTransportSessionNotFoundException
 * appropriate exceptions} to the higher level abstraction layer when needed in order to
 * allow proper state management. The implementation handles servers that are stateful and
 * provide session meta information, but can also communicate with stateless servers that
 * do not provide a session identifier and do not support SSE streams.
 * </p>
 * <p>
 * This implementation does not handle backwards compatibility with the <a href=
 * "https://modelcontextprotocol.io/specification/2024-11-05/basic/transports#http-with-sse">"HTTP
 * with SSE" transport</a>. In order to communicate over the phased-out
 * <code>2024-11-05</code> protocol, use {@link HttpClientSseClientTransport} or
 * {@code WebFluxSseClientTransport}.
 * </p>
 *
 * @author Christian Tzolov
 * @author Daniel Garnier-Moiroux
 * @see <a href=
 * "https://modelcontextprotocol.io/specification/2025-03-26/basic/transports#streamable-http">Streamable
 * HTTP transport specification</a>
 */
// Streamable HTTP 的传输适配：每条出站消息发 POST，同一端点的 GET 可承载服务端
// 主动消息或 SSE 恢复；POST 响应自身也可能是 SSE，而非一次性 JSON。
// activeSession 管理 HTTP 会话 ID 和各 HTTP 交换的 Disposable；它与上层
// McpClientSession 中“JSON-RPC 请求 ID -> 响应 sink”的关联表职责不同。
// 这里只处理 HTTP/SSE、认证重试和传输会话失效，协议握手由 LifecycleInitializer 完成。
public class HttpClientStreamableHttpTransport implements McpClientTransport {

    private static final Logger logger = LoggerFactory.getLogger(HttpClientStreamableHttpTransport.class);

    private static final String DEFAULT_ENDPOINT = "/mcp";

    /**
     * Default maximum number of bytes read for a single inbound message.
     */
    private static final int DEFAULT_MAX_RESPONSE_SIZE = 16 * 1024 * 1024; // 16MiB

    /**
     * HTTP client for sending messages to the server. Uses HTTP POST over the message
     * endpoint
     */
    private final HttpClient httpClient;

    /**
     * HTTP request builder for building requests to send messages to the server
     */
    private final HttpRequest.Builder requestBuilder;

    /**
     * Event type for JSON-RPC messages received through the SSE connection. The server
     * sends messages with this event type to transmit JSON-RPC protocol data.
     */
    private static final String MESSAGE_EVENT_TYPE = "message";

    private static final String APPLICATION_JSON = "application/json";

    private static final String APPLICATION_JSON_UTF8 = "application/json; charset=utf-8";

    private static final String TEXT_EVENT_STREAM = "text/event-stream";

    public static int NOT_FOUND = 404;

    public static int METHOD_NOT_ALLOWED = 405;

    public static int BAD_REQUEST = 400;

    /**
     * Determines whether an SSE event should be treated as a "message" event carrying a
     * JSON-RPC payload.
     *
     * <p>
     * Per the <a href=
     * "https://html.spec.whatwg.org/multipage/server-sent-events.html#event-stream-interpretation">
     * SSE specification (WHATWG HTML Living Standard §9.2.6)</a>, an event with no
     * explicit {@code event:} field MUST be dispatched as a {@code message} event by
     * default. This method applies that rule by treating {@code null} or empty event
     * names as equivalent to {@link #MESSAGE_EVENT_TYPE}.
     *
     * <p>
     * This alignment ensures interoperability with MCP servers that emit bare
     * {@code data:} frames without an accompanying {@code event:} line, which are valid
     * per the SSE spec.
     *
     * @param eventName the SSE event name, which may be {@code null} or empty
     * @return {@code true} if the event should be parsed as a JSON-RPC message
     */
    static boolean isMessageEvent(String eventName) {
        return eventName == null || eventName.isEmpty() || MESSAGE_EVENT_TYPE.equals(eventName);
    }

    private final McpJsonMapper jsonMapper;

    private final URI baseUri;

    private final String endpoint;

    private final boolean openConnectionOnStartup;

    private final McpHttpClientTransportAuthorizationErrorHandler authorizationErrorHandler;

    private final boolean resumableStreams;

    private final McpAsyncHttpClientRequestCustomizer httpRequestCustomizer;

    private final AtomicReference<McpTransportSession<Disposable>> activeSession = new AtomicReference<>();

    private final AtomicReference<Function<Mono<McpSchema.JSONRPCMessage>, Mono<McpSchema.JSONRPCMessage>>> handler = new AtomicReference<>();

    private final AtomicReference<Consumer<Throwable>> exceptionHandler = new AtomicReference<>();

    private final List<String> supportedProtocolVersions;

    private final String latestSupportedProtocolVersion;

    /**
     * Maximum number of bytes read for a single inbound message, whether it arrives on an
     * SSE stream or as a JSON response body.
     */
    private final int maxResponseSize;

    private HttpClientStreamableHttpTransport(McpJsonMapper jsonMapper, HttpClient httpClient,
                                              HttpRequest.Builder requestBuilder, String baseUri, String endpoint, boolean resumableStreams,
                                              boolean openConnectionOnStartup, McpAsyncHttpClientRequestCustomizer httpRequestCustomizer,
                                              McpHttpClientTransportAuthorizationErrorHandler authorizationErrorHandler,
                                              List<String> supportedProtocolVersions, int maxResponseSize) {
        Assert.isTrue(maxResponseSize > 0, "maxResponseSize must be positive");
        this.jsonMapper = jsonMapper;
        this.httpClient = httpClient;
        this.requestBuilder = requestBuilder;
        this.baseUri = URI.create(baseUri);
        this.endpoint = endpoint;
        this.resumableStreams = resumableStreams;
        this.openConnectionOnStartup = openConnectionOnStartup;
        this.authorizationErrorHandler = authorizationErrorHandler;
        // 注意这里已经完成McpTransportSession的创建，其实就是new了一个DefaultMcpTransportSession
        this.activeSession.set(createTransportSession());
        this.httpRequestCustomizer = httpRequestCustomizer;
        // 客户端支持的协议版本列表，当前默认支持：2025-03-26、2025-06-18、2025-11-25
        this.supportedProtocolVersions = Collections.unmodifiableList(supportedProtocolVersions);
        // 获取最新支持的版本
        this.latestSupportedProtocolVersion = this.supportedProtocolVersions.stream()
                .sorted(Comparator.reverseOrder())
                .findFirst()
                .get();
        this.maxResponseSize = maxResponseSize;
    }

    @Override
    public List<String> protocolVersions() {
        return supportedProtocolVersions;
    }

    public static Builder builder(String baseUri) {
        return new Builder(baseUri);
    }

    @Override
    public Mono<Void> connect(Function<Mono<McpSchema.JSONRPCMessage>, Mono<McpSchema.JSONRPCMessage>> handler) {
        // 默认主要是注册入站回调；只有 openConnectionOnStartup 才提前发起 GET。
        // 提前 GET 失败在此被记录并吞掉，connect 完成不表示 MCP initialize 已成功。
        return Mono.defer(() -> {
            // 传入的handler是mono -> mono.doOnNext(McpClientSession::handle)
            this.handler.set(handler);
            // openConnectionOnStartup默认是false
            if (this.openConnectionOnStartup) {
                logger.debug("Eagerly opening connection on startup");
                return this.reconnect(null).onErrorComplete(t -> {
                    logger.warn("Eager connect failed ", t);
                    return true;
                }).then();
            }
            return Mono.empty();
        });
    }

    private McpTransportSession<Disposable> createTransportSession() {
        // 如果sessionId为null就返回Mono.empty()，否则就
        Function<String, Publisher<Void>> onClose = sessionId -> sessionId == null ?
                Mono.empty() : createDelete(sessionId);
        return new DefaultMcpTransportSession(onClose);
    }

    private Publisher<Void> createDelete(String sessionId) {
        var uri = Utils.resolveUri(this.baseUri, this.endpoint);
        return Mono.deferContextual(ctx -> {
                    var builder = this.requestBuilder.copy()
                            .uri(uri)
                            .header("Cache-Control", "no-cache")
                            .header(HttpHeaders.MCP_SESSION_ID, sessionId)
                            .header(HttpHeaders.PROTOCOL_VERSION,
                                    ctx.getOrDefault(McpAsyncClient.NEGOTIATED_PROTOCOL_VERSION,
                                            this.latestSupportedProtocolVersion))
                            .DELETE();
                    var transportContext = ctx.getOrDefault(McpTransportContext.KEY, McpTransportContext.EMPTY);
                    return Mono.from(this.httpRequestCustomizer.customize(builder, "DELETE", uri, null, transportContext));
                })
                .flatMap(requestBuilder -> ResponseBodyHandlers.sendAsync(this.httpClient, requestBuilder.build())
                        // The response is not inspected, but the body still has to be consumed
                        // to release the connection.
                        .flatMapMany(response -> ResponseBodyHandlers.drain(response.body(), this.maxResponseSize))
                        .then())
                .then();
    }

    @Override
    public void setExceptionHandler(Consumer<Throwable> handler) {
        logger.debug("Exception handler registered");
        this.exceptionHandler.set(handler);
    }

    private void handleException(Throwable t) {
        // 服务端不认识当前 HTTP 会话时先换成新传输会话并关闭旧连接，
        // 再通知上层初始化器清理旧 RPC 等待者并重新握手；普通错误不触发这一整套重建。
        logger.debug("Handling exception for session {}", sessionIdOrPlaceholder(
                activeSession.get() != null ? activeSession.get().sessionId() : Optional.empty()), t);
        if (t instanceof McpTransportSessionNotFoundException) {
            // 如果服务端不认识当前HTTP会话时，先创建新的DefaultMcpTransportSession并设置到activeSession中，并获取返回旧的会话
            McpTransportSession<?> invalidSession = this.activeSession.getAndSet(createTransportSession());
            logger.warn("Server does not recognize session {}. Invalidating.", invalidSession.sessionId());
            // 关闭旧的会话
            invalidSession.close();
        }
        Consumer<Throwable> handler = this.exceptionHandler.get();
        if (handler != null) {
            // 如果有设置异常处理逻辑执行
            handler.accept(t);
        }
    }

    private void handleExceptionSafely(Throwable t) {
        try {
            handleException(t);
        } catch (Exception e) {
            logger.error("Error handling exception {}", t.getMessage(), e);
        }
    }

    @Override
    public Mono<Void> closeGracefully() {
        // 原子换成 Closed 哨兵阻止新交换；原会话关闭时取消其登记的 HTTP 连接，
        // 并通过 createTransportSession 提供的 onClose 在有会话 ID 时发送 DELETE。
        return Mono.defer(() -> {
            logger.debug("Graceful close triggered");
            McpTransportSession<Disposable> currentSession = this.activeSession
                    .getAndSet(ClosedMcpTransportSession.INSTANCE);
            if (currentSession != null) {
                return Mono.from(currentSession.closeGracefully());
            }
            return Mono.empty();
        });
    }

    /**
     * Every successfully processed event yields exactly one element, empty when it
     * carries no message, so that callers can tell when the first one has arrived.
     */
    private Flux<Optional<McpSchema.JSONRPCMessage>> consumeSseStream(
            Flow.Publisher<List<ByteBuffer>> body,
            McpTransportStream<Disposable> existingStream) {
        /**
         * HTTP分块 -> UTF-8行 -> SSE事件 -> JSON-RPC。
         * Optional.empty 保留“事件已到达但不含协议消息”的信号，例如服务端 primer；
         * 发送阶段可据此完成，后续再过滤掉空值，避免把空事件交给会话层。
         *
         * 假设服务端发送如下SSE消息，这里decode后返回的lines就是每一行的数据如下
         * id: 102
         * event: message
         * data: {"jsonrpc":"2.0","method":"notifications/tools/list_changed"}
         *
         * 在ResponseBodyHandlers.decodeLines中通过JdkFlowAdapter.flowPublisherToFlux(publisher)持续接收响应体数据
         */
        Flux<String> lines = ResponseBodyHandlers.decodeLines(body, this.maxResponseSize);
        // decodeSseResponse中其实就是解析每一行的内容返回Flux<SseEvent>
        return ResponseBodyHandlers.decodeSseResponse(lines, this.maxResponseSize).flatMap(sseEvent -> {
            if (!isMessageEvent(sseEvent.event())) {
                logger.debug("Received SSE event with type: {}", sseEvent);
                // 如果接收到的event不为空且不为message
                return Flux.just(Optional.empty());
            }
            String data = sseEvent.data();
            if (data == null || data.isBlank()) {
                logger.debug("Skipping SSE event with empty data (stream primer)");
                return Flux.just(Optional.empty());
            }
            try {
                McpSchema.JSONRPCMessage message = McpSchema.deserializeJsonRpcMessage(this.jsonMapper, data);
                Tuple2<Optional<String>, Iterable<McpSchema.JSONRPCMessage>> idWithMessages = Tuples
                        .of(Optional.ofNullable(sseEvent.id()), List.of(message));
                // existingStream一般来说是null
                McpTransportStream<Disposable> sessionStream = existingStream != null ? existingStream
                        : new DefaultMcpTransportStream<>(this.resumableStreams, this::reconnect);
                // 将最新的evenId保存到sessionStream中，然后返回Publisher<McpSchema.JSONRPCMessage>
                return Flux.from(sessionStream.consumeSseStream(Flux.just(idWithMessages))).map(Optional::of);
            } catch (IOException e) {
                return Flux.<Optional<McpSchema.JSONRPCMessage>>error(
                        new McpTransportException("Error parsing JSON-RPC message: " + data, e));
            }
        });
    }

    /**
     * 可以先把reconnect()理解成openGetSseStream()，即向MCP Server发起一个HTTP GET请求，建立一条持续接收服务端消息的SSE通道。
     * 它既负责首次建立SSE连接，也提供了断线后携带事件ID恢复连接的能力。
     * <p>
     * 客户端实际可能同时维护多条HTTP连接: HttpClientStreamableHttpTransport
     * │
     * ├── GET /mcp                  ← reconnect() 建立
     * │   └── SSE 长连接
     * │       ├── 服务端主动通知
     * │       ├── 日志通知
     * │       └── 服务端反向请求
     * │
     * ├── POST /mcp                 ← sendMessage() 建立
     * │   └── application/json 响应
     * │
     * └── POST /mcp                 ← sendMessage() 建立
     * └── text/event-stream 响应
     * ├── 进度通知
     * └── 最终 JSON-RPC 响应
     * <p>
     * reconnect()主要负责上面的第一条连接，同时也承担恢复已有SSE流的设计职责。整个类中有三个与reconnect有关的调用位置且参数都是null
     * - connect(): 启动时提前建立 GET SSE 连接
     * - sendMessage(): 首次初始化传输会话后建立 GET SSE 连接
     * - DefaultMcpTransportStream: 设计用于 SSE 流异常后的恢复
     * <p>
     * stream为空表示没有需要恢复的旧SSE流，尝试建立一条新的GET SSE连接。
     * stream不为空表示尝试恢复之前的SSE流。如果该对象保存了最后一次收到的事件ID，就将其添加到HTTP请求头。
     *
     * 需要注意的是后续服务端主动给客户端发送Event是走的该逻辑里面，sendMessage里面代码虽然看着跟该逻辑有点类似，但是是使用的post请求
     * 服务端HttpServletStreamableServerTransportProvider中的doPost中，是使用的新的链接用完后结束关闭了链接
     */
    private Mono<Disposable> reconnect(McpTransportStream<Disposable> stream) {
        return Mono.deferContextual(ctx -> {
            // 获取消息处理器，其实handler就是：mono -> mono.doOnNext(McpClientSession::handle)
            var rh = this.handler.get();
            if (rh == null) {
                logger.warn("Transport has no request handler registered. Remember to call connect!");
            }
            // 当rh==null时，只会先构造一个返回错误Mono的Lambda
            final Function<Mono<McpSchema.JSONRPCMessage>, Mono<McpSchema.JSONRPCMessage>> requestHandler = rh != null
                    ? rh : msg -> Mono.error(new IllegalStateException("No request handler"));

            // 获取当前的transportSession，当前类的构造方法中已经完成McpTransportSession的创建并设置
            final McpTransportSession<Disposable> transportSession = this.activeSession.get();
            // ClosedMcpTransportSession.INSTANCE则是一个表示传输已经关闭的特殊对象，用来阻止继续建立新的连接
            if (ClosedMcpTransportSession.INSTANCE.equals(transportSession)) {
                throw new McpTransportSessionClosedException();
            }

            if (stream != null) {
                logger.debug("Reconnecting stream {} with lastId {}", stream.streamId(), stream.lastId());
            } else {
                logger.debug("Reconnecting with no prior stream");
            }

            // 保存连接订阅的引用
            final AtomicReference<Disposable> disposableRef = new AtomicReference<>();

            // 创建并启动HTTP GET SSE订阅
            Disposable connection = Mono.deferContextual(connectionCtx -> {
                        // 这里组装请求的uri
                        var uri = Utils.resolveUri(this.baseUri, this.endpoint);
                        // 拷贝一份requestBuilder，注意默认是GET请求
                        HttpRequest.Builder requestBuilder = this.requestBuilder.copy();
                        // 第一次transportSession不为空，但是sessionId为空
                        if (transportSession != null && transportSession.sessionId().isPresent()) {
                            // 如果transportSession不为空且其中sessionId已经存在，将sessionId设置到请求头Mcp-Session-Id
                            // 用于告诉服务端当前请求属于哪个MCP会话
                            requestBuilder = requestBuilder.header(HttpHeaders.MCP_SESSION_ID,
                                    transportSession.sessionId().get());
                        }

                        if (stream != null && stream.lastId().isPresent()) {
                            /**
                             * 添加Last-Event-ID请求头, 用于告诉服务端，客户端上一次接收到的SSE事件ID是多少，可支持SSE断线续传
                             * 下面通过consumeSseStream处理每次SSE响应时，会将覆盖保存最新的Last-Event-ID
                             */
                            requestBuilder = requestBuilder.header(HttpHeaders.LAST_EVENT_ID, stream.lastId().get());
                        }

                        var builder = requestBuilder.uri(uri)
                                // 添加Accept：text/event-stream请求头
                                .header(HttpHeaders.ACCEPT, TEXT_EVENT_STREAM)
                                .header("Cache-Control", "no-cache")
                                // 添加MCP-Protocol-Version请求头，请求头会先从上下文中获取，如果获取不到再返回latestSupportedProtocolVersion
                                .header(HttpHeaders.PROTOCOL_VERSION,
                                        connectionCtx.getOrDefault(McpAsyncClient.NEGOTIATED_PROTOCOL_VERSION,
                                                this.latestSupportedProtocolVersion))
                                // 需要注意这里是GET请求
                                .GET();
                        var transportContext = connectionCtx.getOrDefault(McpTransportContext.KEY, McpTransportContext.EMPTY);
                        return Mono.from(this.httpRequestCustomizer.customize(builder, "GET", uri, null, transportContext));
                    }).flatMapMany(requestBuilder -> {
                        //
                        /**
                         * 在上面的逻辑中完成了request的参数设置，这里直接构建request.如果是首次建立GET SSE连接，最终请求大致如下
                         * GET /mcp HTTP/1.1
                         * Mcp-Session-Id: S1
                         * Accept: text/event-stream
                         * Cache-Control: no-cache
                         * MCP-Protocol-Version: 2025-11-25
                         */
                        var request = requestBuilder.build();
                        /**
                         * 这里之所以使用flatMapMany是因为上游返回的是Mono<HttpResponse<Publisher<List<ByteBuffer>>>>
                         * 但是下游的consumeSseStream(httpResponse.body(), stream)返回的是Flux<Optional<McpSchema.JSONRPCMessage>>可能包含多条消息
                         * 所以需要通过flatMapMany()将一个响应对象转换成一条能够持续产生消息的Flux
                         * Mono<HttpResponse>
                         *         │
                         *         │ flatMapMany
                         *         ▼
                         * Flux<Optional<JSONRPCMessage>>
                         *         │
                         *         ├── 第一条消息
                         *         ├── 第二条消息
                         *         ├── 第三条消息
                         *         └── ……
                         *
                         * 外层Mono完成后，flatMapMany()仍然会保持对内部Flux的订阅，直到内部流结束、失败或者被取消。
                         * 注意flatMapMany()中的Many指的是下游可以产生多条数据，上游仍然只产生一个HttpResponse
                         */
                        return ResponseBodyHandlers.sendAsync(this.httpClient, request).flatMapMany(httpResponse -> {
                            // 获取响应码
                            int statusCode = httpResponse.statusCode();
                            // 认证或授权失败，如403表示服务端Origin校验不通过
                            if (statusCode == 401 || statusCode == 403) {
                                logger.debug("Authorization error in reconnect with code {}", statusCode);
                                var requestSnapshot = new HttpRequestSnapshot(request.uri(), request.method(),
                                        request.headers());
                                // 这里返回的McpHttpClientTransportAuthorizationException用于下面retryWhen(authorizationErrorRetrySpec())中判断
                                return ResponseBodyHandlers.drainThenError(httpResponse.body(), this.maxResponseSize,
                                        new McpHttpClientTransportAuthorizationException(
                                                "Authorization error connecting to SSE stream", requestSnapshot,
                                                toResponseInfo(httpResponse)));
                            }
                            // 服务端可能只支持通过POST进行请求响应，不支持独立的GET SSE通道, 此时客户端消费掉响应体，正常结束这条GET订阅。后续仍然可以使用sendMessage()发起POST请求
                            if (statusCode == METHOD_NOT_ALLOWED) {
                                logger.debug("The server does not support SSE streams, using request-response mode.");
                                return ResponseBodyHandlers.drain(httpResponse.body(), this.maxResponseSize);
                            }
                            // 如果该请求携带了Mcp-Session-Id，并且返回400或404，SDK会认为服务端已经无法识别当前会话。这个分支会触发整个MCP会话的重新初始化
                            if (statusCode < 200 || statusCode >= 300) {
                                return statusError(request, httpResponse);
                            }
                            String contentType = httpResponse.headers()
                                    .firstValue(HttpHeaders.CONTENT_TYPE)
                                    .orElse("")
                                    .toLowerCase();
                            if (!contentType.contains(TEXT_EVENT_STREAM)) {
                                return ResponseBodyHandlers.readThenError(httpResponse.body(), this.maxResponseSize,
                                        "Unrecognized server error when connecting to SSE stream, status code: " + statusCode);
                            }
                            logger.debug("SSE connection established successfully");
                            /**
                             * 响应code码为200且Content-Type为text/event-stream，这才真正进入SSE消息接收流程
                             *
                             * 假设服务端发送如下SSE消息，这里decode后返回的lines就是每一行的数据如下
                             * id: 102
                             * event: message
                             * data: {"jsonrpc":"2.0","method":"notifications/tools/list_changed"}
                             *
                             * 首先通过SseEventParser将消息解析成Flux<SseEvent>，然后遍历过滤掉不合法的，然后将合法的SseEvent解析成McpSchema.JSONRPCMessage
                             * 然后保存id，当下一次请求时会上该id
                             */
                            return consumeSseStream(httpResponse.body(), stream);
                        });
                    })
                    .retryWhen(authorizationErrorRetrySpec()).<McpSchema.JSONRPCMessage>handle(
                            (message, messages) -> message.ifPresent(messages::next))
                    // 执行requestHandler其实就根据jsonrpcMessage类型不同的处理逻辑，其实就是执行McpClientSession::handle
                    .flatMap(jsonrpcMessage -> requestHandler.apply(Mono.just(jsonrpcMessage)))
                    // 如果handle处理异常执行该逻辑
                    .onErrorComplete(t -> {
                        if (t instanceof CompletionException) {
                            t = t.getCause();
                        }
                        this.handleException(t);
                        return true;
                    })
                    .doFinally(s -> {
                        // 原子的获取并清除已经保存的引用
                        Disposable ref = disposableRef.getAndSet(null);
                        if (ref != null) {
                            transportSession.removeConnection(ref);
                        }
                    })
                    .contextWrite(ctx)
                    // 这里才会真正触发上面的执行逻辑，它启动了整条响应式处理链。
                    .subscribe();

            // 将订阅登记到传输会话
            disposableRef.set(connection);
            transportSession.addConnection(connection);
            // 返回订阅控制句柄
            return Mono.just(connection);
        });

    }

    private static HttpResponse.ResponseInfo toResponseInfo(HttpResponse<Flow.Publisher<List<ByteBuffer>>> response) {
        return new HttpClientResponseInfo(response.statusCode(), response.headers(), response.version());
    }

    private record HttpClientResponseInfo(int statusCode, java.net.http.HttpHeaders headers,
                                          HttpClient.Version version) implements HttpResponse.ResponseInfo {
    }

    private Retry authorizationErrorRetrySpec() {
        // 仅重试特定认证异常，次数受handler.maxRetries限制且需处理器返回true。每次重新订阅会重新构造请求并调用customizer，允许刷新凭据后重新附加请求头。
        return Retry.from(companion -> companion.flatMap(retrySignal -> {
            if (!(retrySignal.failure() instanceof McpHttpClientTransportAuthorizationException authException)) {
                // 如果异常类型不是McpHttpClientTransportAuthorizationException直接返回异常
                return Mono.error(retrySignal.failure());
            }
            // authorizationErrorHandler默认为McpHttpClientTransportAuthorizationErrorHandler.NOOP
            // 最大重试次数默认为1，可以自定义修改
            if (retrySignal.totalRetriesInARow() >= this.authorizationErrorHandler.maxRetries()) {
                // 超过最大允许重试次数
                return Mono.error(retrySignal.failure());
            }
            return Mono.deferContextual(ctx -> {
                var transportContext = ctx.getOrDefault(McpTransportContext.KEY, McpTransportContext.EMPTY);
                return Mono
                        .from(this.authorizationErrorHandler.handle(authException.getRequestSnapshot(),
                                authException.getResponseInfo(), transportContext))
                        .switchIfEmpty(Mono.just(false))
                        .flatMap(shouldRetry -> shouldRetry ? Mono.just(retrySignal.totalRetries())
                                : Mono.error(retrySignal.failure()));
            });
        }));
    }

    public String toString(McpSchema.JSONRPCMessage message) {
        try {
            return this.jsonMapper.writeValueAsString(message);
        } catch (IOException e) {
            throw new RuntimeException("Failed to serialize JSON-RPC message", e);
        }
    }

    /**
     * 如果服务端请求客户端，将客户端的响应结果发送给服务端
     *
     * 这里里面很多的代码看着和reconnect中的逻辑非常接近，核心区别主要是这里使用的POST发送请求，可能存在服务端通过非流式响应内容
     */
    public Mono<Void> sendMessage(McpSchema.JSONRPCMessage sentMessage) {
        // 外层Mono在订阅时启动内部HTTP长交换。返回Mono的“发送完成”由首个信号决定，内部流仍可继续接收SSE并调用requestHandler；它不是RPC返回值本身。
        // RPC response无论来自POST还是GET，最终都进入同一个会话层按ID匹配。
        return Mono.create(deliveredSink -> {
            // 获取消息处理器，其实handler就是：mono -> mono.doOnNext(McpClientSession::handle)
            var rh = this.handler.get();
            if (rh == null) {
                logger.warn("Transport has no request handler registered. Remember to call connect!");
            }
            // 一般来说rh不可能为空
            final Function<Mono<McpSchema.JSONRPCMessage>, Mono<McpSchema.JSONRPCMessage>> requestHandler = rh != null
                    ? rh : msg -> Mono.error(new IllegalStateException("No request handler"));

            var transportSession = this.activeSession.get();

            if (ClosedMcpTransportSession.INSTANCE.equals(transportSession)) {
                throw new McpTransportSessionClosedException();
            }

            logger.debug("Sending message {}", sentMessage);

            final AtomicReference<Disposable> disposableRef = new AtomicReference<>();

            Disposable connection = Mono.deferContextual(ctx -> {
                        HttpRequest.Builder requestBuilder = this.requestBuilder.copy();

                        if (transportSession != null && transportSession.sessionId().isPresent()) {
                            // 将当前的sessionId添加到header请求头中
                            requestBuilder = requestBuilder.header(HttpHeaders.MCP_SESSION_ID,
                                    transportSession.sessionId().get());
                        }

                        String jsonBody = this.toString(sentMessage);
                        var uri = Utils.resolveUri(this.baseUri, this.endpoint);
                        // 注意这里构建的是post请求
                        var builder = requestBuilder.uri(uri)
                                // POST请求要求Accept既要有application/json也要有text/event-stream
                                .header(HttpHeaders.ACCEPT, APPLICATION_JSON + ", " + TEXT_EVENT_STREAM)
                                .header(HttpHeaders.CONTENT_TYPE, APPLICATION_JSON_UTF8)
                                .header(HttpHeaders.CACHE_CONTROL, "no-cache")
                                .header(HttpHeaders.PROTOCOL_VERSION,
                                        ctx.getOrDefault(McpAsyncClient.NEGOTIATED_PROTOCOL_VERSION,
                                                this.latestSupportedProtocolVersion))
                                .POST(HttpRequest.BodyPublishers.ofString(jsonBody));
                        var transportContext = ctx.getOrDefault(McpTransportContext.KEY, McpTransportContext.EMPTY);
                        return Mono.from(this.httpRequestCustomizer.customize(builder, "POST", uri, jsonBody, transportContext));
                    }).flatMapMany(requestBuilder -> {
                        var request = requestBuilder.build();
                        // 发送POST请求
                        return ResponseBodyHandlers.sendAsync(this.httpClient, request).flatMapMany(httpResponse -> {
                            int statusCode = httpResponse.statusCode();
                            // 依然判断响应的状态吗是否为认证失败，如果是返回McpHttpClientTransportAuthorizationException异常，下游retryWhen判断是否重试
                            if (statusCode == 401 || statusCode == 403) {
                                logger.debug("Authorization error in sendMessage with code {}", statusCode);
                                var requestSnapshot = new HttpRequestSnapshot(request.uri(), request.method(),
                                        request.headers());
                                return ResponseBodyHandlers.drainThenError(httpResponse.body(), this.maxResponseSize,
                                        new McpHttpClientTransportAuthorizationException(
                                                "Authorization error when sending message", requestSnapshot,
                                                toResponseInfo(httpResponse)));
                            }
                            // 从响应头中获取服务端返回的mcp-session-id传入，如果没有传入空，调用DefaultMcpTransportSession的markInitialized方法
                            if (transportSession.markInitialized(httpResponse.headers().firstValue("mcp-session-id").orElse(null))) {
                                // Fails only when the transport has been closed in the meantime,
                                // in which case there is no stream left to open.
                                // 如果没有完成初始化，就先执行reconnect建立SSE长链接
                                reconnect(null).contextWrite(deliveredSink.contextView()).subscribe(ignored -> {
                                }, t -> logger.debug("Not opening the SSE stream: {}", t.getMessage()));
                            }

                            if (statusCode < 200 || statusCode >= 300) {
                                return statusError(request, httpResponse);
                            }

                            String sessionRepresentation = sessionIdOrPlaceholder(
                                    request.headers().firstValue(HttpHeaders.MCP_SESSION_ID));
                            String contentType = httpResponse.headers()
                                    .firstValue(HttpHeaders.CONTENT_TYPE)
                                    .orElse("")
                                    .toLowerCase();
                            String contentLength = httpResponse.headers().firstValue(HttpHeaders.CONTENT_LENGTH).orElse(null);

                            if (contentType.isBlank() || "0".equals(contentLength) || statusCode == 202) {
                                // 消息被 HTTP 接受但没有 JSON-RPC 消息：排空响应体释放连接。
                                // 对 notification 这是正常发送结果；request 仍等待会话层收到对应 ID。
                                logger.debug("No body returned for POST in session {}", sessionRepresentation);
                                return ResponseBodyHandlers.<Optional<McpSchema.JSONRPCMessage>>drain(httpResponse.body(),
                                                this.maxResponseSize)
                                        .startWith(Optional.empty());
                            } else if (contentType.contains(TEXT_EVENT_STREAM)) {
                                // 如果是流式响应走该逻辑
                                return consumeSseStream(httpResponse.body(), null);
                            } else if (contentType.contains(APPLICATION_JSON)) {
                                // 如果是非流式响应走逻辑，通过decodeAggregateResponse先接收聚合响应全部内容转换成String
                                return ResponseBodyHandlers.decodeAggregateResponse(httpResponse.body(), this.maxResponseSize)
                                        .<Optional<McpSchema.JSONRPCMessage>>handle((data, messages) -> {
                                            if (sentMessage instanceof McpSchema.JSONRPCNotification) {
                                                logger.warn("Notification: {} received non-compliant response: {}", sentMessage,
                                                        Utils.hasText(data) ? data : "[empty]");
                                                messages.next(Optional.empty());
                                                return;
                                            }
                                            try {
                                                // deserializeJsonRpcMessage将String装换成具体的JSONRPCMessage
                                                messages.next(Optional.of(McpSchema.deserializeJsonRpcMessage(jsonMapper, data)));
                                            } catch (IOException e) {
                                                messages.error(new McpTransportException(
                                                        "Error deserializing JSON-RPC message: " + data, e));
                                            }
                                        })
                                        .flux();
                            }
                            // 不是以上任何情况说明也是异常不支持的情况
                            logger.warn("Unknown media type {} returned for POST in session {}", contentType,
                                    sessionRepresentation);
                            return ResponseBodyHandlers.drainThenError(httpResponse.body(), this.maxResponseSize,
                                    new McpTransportException("Unknown media type returned: " + contentType));
                        });
                    })
                    .retryWhen(authorizationErrorRetrySpec())
                    .onErrorMap(CompletionException.class, t -> t.getCause())
                    // sendMessage() is resolved by the first signal only: any later failure
                    // is
                    // merely handled below, as sendMessage() has already completed by then.
                    // An exchange ending without any event still means the server accepted
                    // the message, so completion resolves it successfully too.
                    .switchOnFirst((first, messages) -> {
                        if (first.isOnError()) {
                            // Handled before failing sendMessage(), so that a session the
                            // server does not recognise is already invalidated by the time
                            // the caller learns about it. Consumed here so that it is not
                            // handled a second time below.
                            // Detached from the session first: invalidating the session
                            // closes it, which would otherwise dispose this very exchange and
                            // complete sendMessage() through doOnCancel below.
                            Disposable ref = disposableRef.getAndSet(null);
                            if (ref != null) {
                                transportSession.removeConnection(ref);
                            }
                            handleExceptionSafely(first.getThrowable());
                            deliveredSink.error(first.getThrowable());
                            return Flux.empty();
                        }
                        // 执行触发后续逻辑
                        deliveredSink.success();
                        return messages;
                    }).<McpSchema.JSONRPCMessage>handle((message, messages) -> message.ifPresent(messages::next))
                    // 核心逻辑执行McpClientSession::handle处理后续逻辑
                    .flatMap(jsonRpcMessage -> requestHandler.apply(Mono.just(jsonRpcMessage)))
                    .doFinally(s -> {
                        /**
                         * 这里很关键，会先执行下面的disposableRef.set(connection)将connection设置到disposableRef中，如果服务端关闭链接后，
                         * 会执行这里的逻辑获取到connection, 会判断connection不为空，就执行transportSession.removeConnection
                         *
                         * 注意POST请求每次都是创建一个新的链接，服务端在执行完成后都会关闭掉该链接，不管是正常响应完成、还是异常等情况都会关闭链接触发该逻辑
                         */
                        Disposable ref = disposableRef.getAndSet(null);
                        if (ref != null) {
                            transportSession.removeConnection(ref);
                        }
                    })
                    .onErrorComplete(t -> {
                        handleExceptionSafely(t);
                        return true;
                    })
                    // Closing the session before the first signal cancels the exchange:
                    // complete sendMessage() instead of leaving it pending. A no-op once it
                    // has resolved.
                    // 主要POST请求服务端在处理完请求后会主动关闭链接
                    .doOnCancel(deliveredSink::success)
                    .contextWrite(deliveredSink.contextView())
                    // 正常触发上面的逻辑
                    .subscribe();
            /**
             * 这里很关键，会先执行这里将connection设置到disposableRef中，如果服务端关闭链接后，会执行上面的doFinally逻辑获取到connection
             * 会判断connection不为空，就执行transportSession.removeConnection
             */
            disposableRef.set(connection);
            transportSession.addConnection(connection);
        });

    }

    /**
     * Fails the exchange over a response with an error status. A session id the server
     * does not recognise invalidates the session; any other failure carries the response
     * body, which is what the server said about it.
     */
    private <T> Flux<T> statusError(HttpRequest request, HttpResponse<Flow.Publisher<List<ByteBuffer>>> response) {
        // 400/404 只有在“这次请求实际携带会话 ID”时才按会话失效处理。
        // 未携带 ID 的 404 是端点错误，不能因此无条件启动重新初始化循环。
        int statusCode = response.statusCode();
        // Classify the response against the session id that this very request carried,
        // rather than the one currently held by the session, which can be established
        // concurrently. Some implementations return 400 rather than 404 for a session id
        // they do not know about.
        // https://github.com/modelcontextprotocol/typescript-sdk/issues/389
        Optional<String> sessionId = request.headers().firstValue(HttpHeaders.MCP_SESSION_ID);
        if ((statusCode == NOT_FOUND || statusCode == BAD_REQUEST) && sessionId.isPresent()) {
            logger.debug("Session not found for session ID: {}", sessionId.get());
            return ResponseBodyHandlers.drainThenError(response.body(), this.maxResponseSize,
                    new McpTransportSessionNotFoundException(sessionId.get()));
        }
        String failure = statusCode == NOT_FOUND ? "Server Not Found. Status code:" + statusCode
                : statusCode == BAD_REQUEST ? "Bad Request. Status code:" + statusCode
                : "Received unexpected status code: " + statusCode;
        return ResponseBodyHandlers.readThenError(response.body(), this.maxResponseSize, failure);
    }

    private static String sessionIdOrPlaceholder(Optional<String> sessionId) {
        return sessionId.orElse("[missing_session_id]");
    }

    @Override
    public <T> T unmarshalFrom(Object data, TypeRef<T> typeRef) {
        return this.jsonMapper.convertValue(data, typeRef);
    }

    /**
     * Builder for {@link HttpClientStreamableHttpTransport}.
     */
    public static class Builder {
        // 服务端的域名或者地址信息
        private final String baseUri;
        // 用于请求和响应的序列化与反序列化
        private McpJsonMapper jsonMapper;
        // 用于创建HttpClient，可以通过clientBuilder方法修改参数
        private HttpClient.Builder clientBuilder = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1);
        // 默认的endpoint路由为/mcp
        private String endpoint = DEFAULT_ENDPOINT;

        private boolean resumableStreams = true;

        private boolean openConnectionOnStartup = false;

        private HttpRequest.Builder requestBuilder = HttpRequest.newBuilder();

        private final List<McpAsyncHttpClientRequestCustomizer> httpRequestCustomizers = new ArrayList<>();
        // 连接超时时间，默认10秒
        private Duration connectTimeout = Duration.ofSeconds(10);
        // 默认支持的协议版本：2025-03-26、2025-06-18、2025-11-25
        private List<String> supportedProtocolVersions = List.of(ProtocolVersions.MCP_2025_03_26,
                ProtocolVersions.MCP_2025_06_18, ProtocolVersions.MCP_2025_11_25);

        private McpHttpClientTransportAuthorizationErrorHandler authorizationErrorHandler = McpHttpClientTransportAuthorizationErrorHandler.NOOP;
        // 最大响应体的大小限制，默认是16M，可以通过maxResponseSize方法修改
        private int maxResponseSize = DEFAULT_MAX_RESPONSE_SIZE;

        /**
         * Creates a new builder with the specified base URI.
         *
         * @param baseUri the base URI of the MCP server
         */
        private Builder(String baseUri) {
            Assert.hasText(baseUri, "baseUri must not be empty");
            this.baseUri = baseUri;
        }

        /**
         * Sets the HTTP client builder.
         *
         * @param clientBuilder the HTTP client builder
         * @return this builder
         */
        public Builder clientBuilder(HttpClient.Builder clientBuilder) {
            Assert.notNull(clientBuilder, "clientBuilder must not be null");
            this.clientBuilder = clientBuilder;
            return this;
        }

        /**
         * Customizes the HTTP client builder.
         *
         * @param clientCustomizer the consumer to customize the HTTP client builder
         * @return this builder
         */
        public Builder customizeClient(final Consumer<HttpClient.Builder> clientCustomizer) {
            Assert.notNull(clientCustomizer, "clientCustomizer must not be null");
            clientCustomizer.accept(clientBuilder);
            return this;
        }

        /**
         * Sets the HTTP request builder.
         *
         * @param requestBuilder the HTTP request builder
         * @return this builder
         */
        public Builder requestBuilder(HttpRequest.Builder requestBuilder) {
            Assert.notNull(requestBuilder, "requestBuilder must not be null");
            this.requestBuilder = requestBuilder;
            return this;
        }

        /**
         * Configure a custom {@link McpJsonMapper} implementation to use.
         *
         * @param jsonMapper instance to use
         * @return the builder instance
         */
        public Builder jsonMapper(McpJsonMapper jsonMapper) {
            Assert.notNull(jsonMapper, "jsonMapper must not be null");
            this.jsonMapper = jsonMapper;
            return this;
        }

        /**
         * Configure the endpoint to make HTTP requests against.
         *
         * @param endpoint endpoint to use
         * @return the builder instance
         */
        public Builder endpoint(String endpoint) {
            Assert.hasText(endpoint, "endpoint must be a non-empty String");
            this.endpoint = endpoint;
            return this;
        }

        /**
         * Configure whether to use the stream resumability feature by keeping track of
         * SSE event ids.
         *
         * @param resumableStreams if {@code true} event ids will be tracked and upon
         *                         disconnection, the last seen id will be used upon reconnection as a header to
         *                         resume consuming messages.
         * @return the builder instance
         */
        public Builder resumableStreams(boolean resumableStreams) {
            this.resumableStreams = resumableStreams;
            return this;
        }

        /**
         * Configure whether the client should open an SSE connection upon startup. Not
         * all servers support this (although it is in theory possible with the current
         * specification), so use with caution. By default, this value is {@code false}.
         *
         * @param openConnectionOnStartup if {@code true} the {@link #connect(Function)}
         *                                method call will try to open an SSE connection before sending any JSON-RPC
         *                                request
         * @return the builder instance
         */
        public Builder openConnectionOnStartup(boolean openConnectionOnStartup) {
            this.openConnectionOnStartup = openConnectionOnStartup;
            return this;
        }

        /**
         * Sets the customizer for {@link HttpRequest.Builder}, to modify requests before
         * executing them. The customizer is internally converted to
         * {@link McpAsyncHttpClientRequestCustomizer}.
         * <p>
         * This replaces all customizers previously registered on this builder.
         * <p>
         * Do NOT use a blocking {@link McpSyncHttpClientRequestCustomizer} in a
         * non-blocking context. Use
         * {@link #asyncHttpRequestCustomizer(McpAsyncHttpClientRequestCustomizer)}
         * instead.
         *
         * @param syncHttpRequestCustomizer the request customizer
         * @return this builder
         * @deprecated Use {@link #addHttpRequestCustomizer} instead.
         */
        @Deprecated
        public Builder httpRequestCustomizer(McpSyncHttpClientRequestCustomizer syncHttpRequestCustomizer) {
            Assert.notNull(syncHttpRequestCustomizer, "syncHttpRequestCustomizer must not be null");
            this.httpRequestCustomizers.clear();
            return addHttpRequestCustomizer(syncHttpRequestCustomizer);
        }

        /**
         * Sets the customizer for {@link HttpRequest.Builder}, to modify requests before
         * executing them.
         * <p>
         * This replaces all customizers previously registered on this builder.
         * <p>
         * Do NOT use a blocking implementation in a non-blocking context.
         *
         * @param asyncHttpRequestCustomizer the request customizer
         * @return this builder
         * @deprecated Use {@link #addAsyncHttpRequestCustomizer} instead.
         */
        @Deprecated
        public Builder asyncHttpRequestCustomizer(McpAsyncHttpClientRequestCustomizer asyncHttpRequestCustomizer) {
            Assert.notNull(asyncHttpRequestCustomizer, "asyncHttpRequestCustomizer must not be null");
            this.httpRequestCustomizers.clear();
            return addAsyncHttpRequestCustomizer(asyncHttpRequestCustomizer);
        }

        /**
         * Adds a customizer for {@link HttpRequest.Builder}, to modify requests before
         * executing them. Customizers are applied in the order they are added, after
         * those already registered on this builder. The customizer is internally
         * converted to {@link McpAsyncHttpClientRequestCustomizer}.
         * <p>
         * Do NOT use a blocking {@link McpSyncHttpClientRequestCustomizer} in a
         * non-blocking context. Use
         * {@link #addAsyncHttpRequestCustomizer(McpAsyncHttpClientRequestCustomizer)}
         * instead.
         *
         * @param syncHttpRequestCustomizer the request customizer
         * @return this builder
         */
        public Builder addHttpRequestCustomizer(McpSyncHttpClientRequestCustomizer syncHttpRequestCustomizer) {
            Assert.notNull(syncHttpRequestCustomizer, "syncHttpRequestCustomizer must not be null");
            this.httpRequestCustomizers.add(McpAsyncHttpClientRequestCustomizer.fromSync(syncHttpRequestCustomizer));
            return this;
        }

        /**
         * Adds a customizer for {@link HttpRequest.Builder}, to modify requests before
         * executing them. Customizers are applied in the order they are added, after
         * those already registered on this builder.
         * <p>
         * Do NOT use a blocking implementation in a non-blocking context.
         *
         * @param asyncHttpRequestCustomizer the request customizer
         * @return this builder
         */
        public Builder addAsyncHttpRequestCustomizer(McpAsyncHttpClientRequestCustomizer asyncHttpRequestCustomizer) {
            Assert.notNull(asyncHttpRequestCustomizer, "asyncHttpRequestCustomizer must not be null");
            this.httpRequestCustomizers.add(asyncHttpRequestCustomizer);
            return this;
        }

        /**
         * Provides access to the mutable list of request customizers registered on this
         * builder, so they can be inspected, reordered, added or removed. Customizers are
         * applied in list order. Synchronous customizers registered through
         * {@link #httpRequestCustomizer(McpSyncHttpClientRequestCustomizer)} or
         * {@link #addHttpRequestCustomizer(McpSyncHttpClientRequestCustomizer)} appear in
         * the list wrapped as {@link McpAsyncHttpClientRequestCustomizer}.
         *
         * @param customizersConsumer a consumer of the list of customizers
         * @return this builder
         */
        public Builder asyncHttpRequestCustomizers(
                Consumer<List<McpAsyncHttpClientRequestCustomizer>> customizersConsumer) {
            Assert.notNull(customizersConsumer, "customizersConsumer must not be null");
            customizersConsumer.accept(this.httpRequestCustomizers);
            return this;
        }

        /**
         * Sets the handler to be used when the server responds with HTTP 401 or HTTP 403
         * when sending a message.
         *
         * @param authorizationErrorHandler the handler
         * @return this builder
         * @deprecated in favor of
         * {@link #authorizationErrorHandler(McpHttpClientTransportAuthorizationErrorHandler)}
         */
        @Deprecated(forRemoval = true, since = "2.0.0")
        public Builder authorizationErrorHandler(McpHttpClientAuthorizationErrorHandler authorizationErrorHandler) {
            this.authorizationErrorHandler = new McpHttpClientTransportAuthorizationErrorHandler() {
                @Override
                public Publisher<Boolean> handle(HttpRequestSnapshot requestSnapshot,
                                                 HttpResponse.ResponseInfo responseInfo, McpTransportContext context) {
                    return authorizationErrorHandler.handle(responseInfo, context);
                }

                @Override
                public int maxRetries() {
                    return authorizationErrorHandler.maxRetries();
                }
            };
            return this;
        }

        /**
         * Sets the handler to be used when the server responds with HTTP 401 or HTTP 403
         * when sending a message.
         *
         * @param authorizationErrorHandler the handler
         * @return this builder
         */
        public Builder authorizationErrorHandler(
                McpHttpClientTransportAuthorizationErrorHandler authorizationErrorHandler) {
            this.authorizationErrorHandler = authorizationErrorHandler;
            return this;
        }

        /**
         * Sets the connection timeout for the HTTP client.
         *
         * @param connectTimeout the connection timeout duration
         * @return this builder
         */
        public Builder connectTimeout(Duration connectTimeout) {
            Assert.notNull(connectTimeout, "connectTimeout must not be null");
            this.connectTimeout = connectTimeout;
            return this;
        }

        /**
         * Sets the list of supported protocol versions used in version negotiation. By
         * default, the client will send the latest of those versions in the
         * {@code MCP-Protocol-Version} header.
         * <p>
         * Setting this value only updates the values used in version negotiation, and
         * does NOT impact the actual capabilities of the transport. It should only be
         * used for compatibility with servers having strict requirements around the
         * {@code MCP-Protocol-Version} header.
         *
         * @param supportedProtocolVersions protocol versions supported by this transport
         * @return this builder
         * @see <a href=
         * "https://modelcontextprotocol.io/specification/2024-11-05/basic/lifecycle#version-negotiation">version
         * negotiation specification</a>
         * @see <a href=
         * "https://modelcontextprotocol.io/specification/2025-06-18/basic/transports#protocol-version-header">Protocol
         * Version Header</a>
         */
        public Builder supportedProtocolVersions(List<String> supportedProtocolVersions) {
            Assert.notEmpty(supportedProtocolVersions, "supportedProtocolVersions must not be empty");
            this.supportedProtocolVersions = Collections.unmodifiableList(supportedProtocolVersions);
            return this;
        }

        /**
         * Sets the maximum number of bytes read for a single inbound message, whether it
         * arrives on an SSE stream or as a JSON response body. A peer that sends a larger
         * message (or never terminates one) has its stream aborted instead of forcing the
         * transport to buffer it in memory. Defaults to 16MiB.
         *
         * <p>
         * The bound applies per message, not to the stream as a whole: a long-lived SSE
         * stream may deliver any number of messages, each up to this size. SSE field
         * framing is allowed a small amount of headroom on top of this size, so a message
         * of exactly this many bytes is still accepted.
         *
         * @param maxResponseSize the maximum inbound message size, in bytes
         * @return this builder
         */
        public Builder maxResponseSize(int maxResponseSize) {
            Assert.isTrue(maxResponseSize > 0, "maxResponseSize must be positive");
            this.maxResponseSize = maxResponseSize;
            return this;
        }

        /**
         * Construct a fresh instance of {@link HttpClientStreamableHttpTransport} using
         * the current builder configuration.
         *
         * @return a new instance of {@link HttpClientStreamableHttpTransport}
         */
        public HttpClientStreamableHttpTransport build() {
            // connectTimeout连接超时时间默认是10秒，构建出HttpClient用于客户端服务端通信的组件
            HttpClient httpClient = this.clientBuilder.connectTimeout(this.connectTimeout).build();
            // 实例化HttpClientStreamableHttpTransport
            return new HttpClientStreamableHttpTransport(jsonMapper == null ? McpJsonDefaults.getMapper() : jsonMapper,
                    httpClient, requestBuilder, baseUri, endpoint, resumableStreams, openConnectionOnStartup,
                    httpRequestCustomizer(), authorizationErrorHandler, supportedProtocolVersions, maxResponseSize);
        }

        private McpAsyncHttpClientRequestCustomizer httpRequestCustomizer() {
            Assert.noNullElements(this.httpRequestCustomizers, "httpRequestCustomizers must not contain null elements");
            return switch (this.httpRequestCustomizers.size()) {
                case 0 -> McpAsyncHttpClientRequestCustomizer.NOOP;
                case 1 -> this.httpRequestCustomizers.get(0);
                default -> new DelegatingMcpAsyncHttpClientRequestCustomizer(List.copyOf(this.httpRequestCustomizers));
            };
        }

    }

}
