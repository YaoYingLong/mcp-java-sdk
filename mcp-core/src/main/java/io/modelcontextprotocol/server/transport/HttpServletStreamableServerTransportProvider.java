/*
 * Copyright 2024-2026 the original author or authors.
 */

package io.modelcontextprotocol.server.transport;

import java.io.IOException;
import java.io.PrintWriter;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.TypeRef;
import io.modelcontextprotocol.server.McpTransportContextExtractor;
import io.modelcontextprotocol.spec.HttpHeaders;
import io.modelcontextprotocol.spec.McpError;
import io.modelcontextprotocol.spec.McpSchema;
import io.modelcontextprotocol.spec.McpSession;
import io.modelcontextprotocol.spec.McpStreamableServerSession;
import io.modelcontextprotocol.spec.McpStreamableServerTransport;
import io.modelcontextprotocol.spec.McpStreamableServerTransportProvider;
import io.modelcontextprotocol.spec.McpTransportException;
import io.modelcontextprotocol.spec.ProtocolVersions;
import io.modelcontextprotocol.util.Assert;
import io.modelcontextprotocol.util.KeepAliveScheduler;
import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.annotation.WebServlet;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Server-side implementation of the Model Context Protocol (MCP) streamable transport
 * layer using HTTP with Server-Sent Events (SSE) through HttpServlet. This implementation
 * provides a bridge between synchronous HttpServlet operations and reactive programming
 * patterns to maintain compatibility with the reactive transport interface.
 *
 * <p>
 * This is the HttpServlet equivalent of
 * {@link io.modelcontextprotocol.server.transport.WebMvcStreamableServerTransportProvider}
 * for the core MCP module, providing streamable HTTP transport functionality without
 * Spring dependencies.
 *
 * @author Zachary German
 * @author Christian Tzolov
 * @author Dariusz Jędrzejczyk
 * @author Daniel Garnier-Moiroux
 * @see McpStreamableServerTransportProvider
 * @see HttpServlet
 */
@WebServlet(asyncSupported = true)
/*
 * Streamable HTTP的Servlet适配：同一mcpEndpoint由HTTP动词和消息类型分路。POST initialize创建会话并返回
 * mcp-session-id；普通POST请求建立本次SSE响应流；POST响应/通知交给session.accept并返回202；GET建立可选的长期
 * SSE监听流；DELETE删除会话。 此处负责HTTP校验、会话寻址与连接所有权，方法对应的业务路由仍在McpAsyncServer。 使用Servlet
 * AsyncContext管理连接并不等于全链路非阻塞：多处 block() 仍等待响应式处理完成。
 */
public class HttpServletStreamableServerTransportProvider extends HttpServlet
        implements McpStreamableServerTransportProvider {

    /**
     * Default maximum size of a single request body: 16 MiB (16 * 1024 * 1024 bytes).
     */
    private static final int DEFAULT_REQUEST_MAX_SIZE = 16 * 1024 * 1024;

    private static final Logger logger = LoggerFactory.getLogger(HttpServletStreamableServerTransportProvider.class);

    /**
     * Event type for JSON-RPC messages sent through the SSE connection.
     */
    public static final String MESSAGE_EVENT_TYPE = "message";

    /**
     * Event type for sending the message endpoint URI to clients.
     */
    public static final String ENDPOINT_EVENT_TYPE = "endpoint";

    /**
     * Header name for the response media types accepted by the requester.
     */
    private static final String ACCEPT = "Accept";

    public static final String UTF_8 = "UTF-8";

    public static final String APPLICATION_JSON = "application/json";

    public static final String TEXT_EVENT_STREAM = "text/event-stream";

    public static final String FAILED_TO_SEND_ERROR_RESPONSE = "Failed to send error response: {}";

    /**
     * The endpoint URI where clients should send their JSON-RPC messages. Defaults to
     * "/mcp".
     */
    private final String mcpEndpoint;

    /**
     * Flag indicating whether DELETE requests are disallowed on the endpoint.
     */
    private final boolean disallowDelete;

    private final McpJsonMapper jsonMapper;

    /**
     * Maximum size, in bytes, of a single request body accepted by this transport.
     */
    private final int requestMaxSize;

    private McpStreamableServerSession.Factory sessionFactory;

    /**
     * Map of active client sessions, keyed by mcp-session-id.
     */
    private final ConcurrentHashMap<String, McpStreamableServerSession> sessions = new ConcurrentHashMap<>();

    /**
     * IDs of the sessions which received a request since the last sweep. The set is
     * swapped for an empty one on every sweep, so it only ever holds the activity of the
     * current interval. Only populated when a sweeper runs, as nothing would ever swap it
     * otherwise.
     * <p>
     * 用于记录当前扫描周期内有请求活动的sessionId
     */
    private final AtomicReference<Set<String>> activeSessions = new AtomicReference<>(ConcurrentHashMap.newKeySet());

    private McpTransportContextExtractor<HttpServletRequest> contextExtractor;

    /**
     * Flag indicating if the transport is shutting down.
     */
    private volatile boolean isClosing = false;

    /**
     * Keep-alive scheduler for managing session pings. Activated if keepAliveInterval is
     * set. Disabled by default.
     */
    private KeepAliveScheduler keepAliveScheduler;

    /**
     * Periodic eviction of the sessions no client came back to. {@code null} if no
     * sessionSweepInterval is set, in which case sessions are never reclaimed.
     */
    private final Disposable sessionSweeper;

    private static Duration SESSION_SWEEP_TIMEOUT = Duration.ofSeconds(30);

    /**
     * Security validator for validating HTTP requests.
     */
    private final ServerHttpHeaderValidator httpHeaderValidator;

    /**
     * Constructs a new HttpServletStreamableServerTransportProvider instance.
     *
     * @param jsonMapper           The JsonMapper to use for JSON serialization/deserialization of
     *                             messages.
     * @param mcpEndpoint          The endpoint URI where clients should send their JSON-RPC
     *                             messages via HTTP. This endpoint will handle GET, POST, and DELETE requests.
     * @param disallowDelete       Whether to disallow DELETE requests on the endpoint.
     * @param contextExtractor     The extractor for transport context from the request.
     * @param keepAliveInterval    The interval for keep-alive pings. If null, no keep-alive
     *                             will be scheduled.
     * @param httpHeaderValidator  The HTTP header validator for validating HTTP requests.
     * @param requestMaxSize       The maximum size, in bytes, of a single request body. Must be
     *                             positive.
     * @param sessionSweepInterval The interval at which idle sessions are evicted. If
     *                             null, no sweeping will be scheduled.
     * @throws IllegalArgumentException if any parameter is null
     */
    private HttpServletStreamableServerTransportProvider(McpJsonMapper jsonMapper, String mcpEndpoint,
                                                         boolean disallowDelete, McpTransportContextExtractor<HttpServletRequest> contextExtractor,
                                                         Duration keepAliveInterval, ServerHttpHeaderValidator httpHeaderValidator, int requestMaxSize,
                                                         Duration sessionSweepInterval) {
        Assert.notNull(jsonMapper, "JsonMapper must not be null");
        Assert.notNull(mcpEndpoint, "MCP endpoint must not be null");
        Assert.notNull(contextExtractor, "Context extractor must not be null");
        Assert.notNull(httpHeaderValidator, "HTTP header validator must not be null");
        Assert.isTrue(requestMaxSize > 0, "requestMaxSize must be positive");

        this.jsonMapper = jsonMapper;
        this.mcpEndpoint = mcpEndpoint;
        this.disallowDelete = disallowDelete;
        this.contextExtractor = contextExtractor;
        this.httpHeaderValidator = httpHeaderValidator;
        // 请求体最大限制，默认为16M
        this.requestMaxSize = requestMaxSize;
        /**
         * keepAliveInterval默认是30分钟，如果服务端长时间没有通知或请求下发，Nginx/ALB 等反向代理会因空闲超时静默掐断连接；
         * 同时，若客户端进程崩溃且未发 TCP FIN/RST，操作系统在服务端不向 Socket 写数据时不会报错
         * 仅针对当前持有开放监听流（hasListeningStream）的会话定期发送 ping；一旦客户端在一个周期内未应答，就通过 onPingFailure 释放死掉的监听流
         */
        if (keepAliveInterval != null) {
            this.keepAliveScheduler = KeepAliveScheduler.builder(this::sessionsToPing)
                    .initialDelay(keepAliveInterval)
                    .interval(keepAliveInterval)
                    .onPingFailure(session -> {
                        // The stream the ping was written to is dead. The session survives:
                        // the client may reconnect to it, and the idle timeout reclaims it if
                        // it never does.
                        if (session instanceof McpStreamableServerSession streamableSession) {
                            streamableSession.releaseListeningStream();
                        }
                    })
                    .build();

            this.keepAliveScheduler.start();
        }
        // 默认每 30 分钟执行一次startSessionSweeper周期性扫描
        this.sessionSweeper = sessionSweepInterval == null ? null : startSessionSweeper(sessionSweepInterval);
    }

    /**
     * Schedules the periodic eviction of idle sessions.
     *
     * @param sessionSweepInterval the interval between two sweeps
     * @return the handle on the scheduled sweeps, to be disposed when the transport shuts
     * down
     */
    private Disposable startSessionSweeper(Duration sessionSweepInterval) {
        return Flux.interval(sessionSweepInterval, sessionSweepInterval,
                        Schedulers.newSingle("streamable-http-server-transport-session-sweeper"))
                .concatMap(
                        // 核心逻辑在sweepSessions方法中
                        tick -> sweepSessions().doOnError(e -> logger.error("Session sweep failed", e)).onErrorComplete())
                .subscribe(next -> {
                }, error -> logger.error("Session sweeper error", error));
    }

    /**
     * Evicts the sessions no client is using anymore. A session is kept if it holds an
     * open stream, which a client can legitimately sit on without ever writing to it, or
     * if it received a request during the interval which just elapsed. Anything else is a
     * session whose client went away without deleting it: the protocol lets a client
     * reconnect to a session, so nothing else ever reclaims it.
     *
     * @return a Mono completing once every evicted session has been closed
     */
    // 按一个扫描周期交换活动ID集合：仍有任意开放流，或上个周期收到请求的会话都会保留。
    // 仅空闲且无连接者被条件remove后关闭；这是会话回收策略，不是从最后一次请求起的精确超时。
    private Mono<Void> sweepSessions() {
        if (this.isClosing) {
            return Mono.empty();
        }
        // 获取所有active的sessionId列表, 并将activeSessions设置为空列表
        Set<String> active = this.activeSessions.getAndSet(ConcurrentHashMap.newKeySet());
        // 遍历所有的McpStreamableServerSession
        return Flux.fromIterable(this.sessions.values()).filter(session -> {
            // 存在GET监听流或存在尚未完成的POST响应流, 没有开放流但本周期收到过请求的session保留
            if (session.hasOpenStream() || active.contains(session.getId())) {
                return false;
            }
            return this.sessions.remove(session.getId(), session);
        }).flatMap(session -> {
            logger.debug("Evicting idle session {}", session.getId());
            return session.closeGracefully()
                    .timeout(SESSION_SWEEP_TIMEOUT)
                    .doOnError(e -> logger.warn("Failed to close idle session {}: {}", session.getId(), e.getMessage()))
                    .onErrorComplete();
        }).then();
    }

    /**
     * Records that the given session is being used, so that the next sweep does not
     * mistake it for a session whose client is gone.
     *
     * @param sessionId the session the current request belongs to
     */
    private void markSessionActive(String sessionId) {
        if (this.sessionSweeper == null) {
            // No sweep ever swaps the set of active sessions, so recording activity would
            // only accumulate the ID of every session which ever issued a request
            return;
        }
        // 用于记录当前扫描周期内有请求活动的sessionId
        this.activeSessions.get().add(sessionId);
    }

    /**
     * Returns the sessions a keep-alive ping can be sent to, that is the sessions having
     * a listening stream. A session without one, e.g. a client which only ever issues
     * POST requests, has nothing to write a ping to: pinging it would fail on every
     * interval without ever telling us anything about the client being alive.
     *
     * @return the sessions to ping
     */
    private Flux<McpSession> sessionsToPing() {
        if (this.isClosing) {
            return Flux.empty();
        }
        return Flux.fromIterable(this.sessions.values())
                .filter(McpStreamableServerSession::hasListeningStream)
                .cast(McpSession.class);
    }

    @Override
    public void setSessionFactory(McpStreamableServerSession.Factory sessionFactory) {
        // 默认会在McpAsyncServer构造方法中被调用，设置DefaultMcpStreamableServerSessionFactory
        this.sessionFactory = sessionFactory;
    }

    /**
     * Broadcasts a notification to all connected clients through their SSE connections.
     * If any errors occur during sending to a particular client, they are logged but
     * don't prevent sending to other clients.
     *
     * @param method The method name for the notification
     * @param params The parameters for the notification
     * @return A Mono that completes when the broadcast attempt is finished
     */
    @Override
    public Mono<Void> notifyClients(String method, Object params) {
        if (this.sessions.isEmpty()) {
            logger.debug("No active sessions to broadcast message to");
            return Mono.empty();
        }

        logger.debug("Attempting to broadcast message to {} active sessions", this.sessions.size());

        return Mono.fromRunnable(() -> {
            this.sessions.values().parallelStream().forEach(session -> {
                try {
                    session.sendNotification(method, params).block();
                } catch (Exception e) {
                    logger.info("Failed to send message to session {}: {}", session.getId(), e.getMessage());
                }
            });
        });
    }

    @Override
    public Mono<Void> notifyClient(String sessionId, String method, Object params) {
        return Mono.defer(() -> {
            McpStreamableServerSession session = this.sessions.get(sessionId);
            if (session == null) {
                logger.debug("Session {} not found", sessionId);
                return Mono.empty();
            }
            return session.sendNotification(method, params);
        });
    }

    /**
     * Initiates a graceful shutdown of the transport.
     *
     * @return A Mono that completes when all cleanup operations are finished
     */
    @Override
    // Provider 拥有会话表、保活器和清扫任务；订阅关闭后拒绝新请求，关闭各会话，再停后台任务。
    // 不是等待任意业务无限执行完毕的全局屏障，具体流与待响应请求由 Session 的关闭语义处理。
    public Mono<Void> closeGracefully() {
        return Mono.fromRunnable(() -> {
            this.isClosing = true;
            logger.debug("Initiating graceful shutdown with {} active sessions", this.sessions.size());

            this.sessions.values().parallelStream().forEach(session -> {
                try {
                    session.closeGracefully().block();
                } catch (Exception e) {
                    logger.warn("Failed to close session {}: {}", session.getId(), e.getMessage());
                }
            });

            this.sessions.clear();
        }).then().doOnSuccess(v -> {
            sessions.clear();
            logger.debug("Graceful shutdown completed");
            if (this.keepAliveScheduler != null) {
                this.keepAliveScheduler.shutdown();
            }
            if (this.sessionSweeper != null) {
                this.sessionSweeper.dispose();
            }
        });
    }

    /**
     * Handles GET requests to establish SSE connections and message replay.
     *
     * @param request  The HTTP servlet request
     * @param response The HTTP servlet response
     * @throws ServletException If a servlet-specific error occurs
     * @throws IOException      If an I/O error occurs
     */
    @Override
    // GET不创建会话，必须使用初始化获得的mcp-session-id。客户端可以只发POST而从不建立GET。
    // 新GET替换旧监听连接；AsyncListener的释放回调只断开流，保留逻辑会话与待匹配请求。
    protected void doGet(HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {

        /**
         * GET /mcp HTTP/1.1
         * Accept: text/event-stream
         * Mcp-Session-Id: s-001
         *
         * GET请求的目的是为服务端建立一条可以主动向客户端发送消息的长期连接
         * - 工具列表变化通知。
         * - 资源变化通知。
         * - 服务端心跳请求。
         * - 与当前工具调用无关的服务端主动消息。
         */
        String requestURI = request.getRequestURI();
        if (!requestURI.endsWith(mcpEndpoint)) {
            // 如果请求地址不是设置的mcpEndpoint就直接响应错误
            response.sendError(HttpServletResponse.SC_NOT_FOUND);
            return;
        }

        if (this.isClosing) {
            // 如果已经关闭直接响应错误
            response.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Server is shutting down");
            return;
        }

        try {
            this.httpHeaderValidator.validate(new HttpServletHeaderAccessor(request));
        } catch (ServerTransportSecurityException e) {
            response.sendError(e.getStatusCode(), e.getMessage());
            return;
        }

        List<String> badRequestErrors = new ArrayList<>();

        // Accept请求头必须要包含text/event-stream，在post请求Accept请求头必须要包含text/event-stream和application/json
        String accept = request.getHeader(ACCEPT);
        if (accept == null || !accept.contains(TEXT_EVENT_STREAM)) {
            badRequestErrors.add("text/event-stream required in Accept header");
        }
        // 从请求头获取已有的sessionId
        String sessionId = request.getHeader(HttpHeaders.MCP_SESSION_ID);
        // sessionId必须要存在且不能为空
        if (sessionId == null || sessionId.isBlank()) {
            badRequestErrors.add("Session ID required in mcp-session-id header");
        }

        if (!badRequestErrors.isEmpty()) {
            // 如果sessionId为空或者Accept请求头不包含text/event-stream，返回400
            String combinedMessage = String.join("; ", badRequestErrors);
            this.responseError(response, HttpServletResponse.SC_BAD_REQUEST,
                    McpError.builder(McpSchema.ErrorCodes.METHOD_NOT_FOUND).message(combinedMessage).build());
            return;
        }
        // 通过sessionId获取McpStreamableServerSession
        McpStreamableServerSession session = this.sessions.get(sessionId);

        if (session == null) {
            // 如果对应的McpStreamableServerSession不存在直接返回404
            response.sendError(HttpServletResponse.SC_NOT_FOUND);
            return;
        }
        this.markSessionActive(sessionId);

        logger.debug("Handling GET request for session: {}", sessionId);
        /**
         * 在构造HttpServletStreamableServerTransportProvider时传入的自定义的McpTransportContextExtractor
         * 用是将HttpServletRequest中的信息自定义的提取出来用于后续执行逻辑中作为reactor的上下文
         *
         * 实际就是利用Reactor Context传递HTTP请求级别的上下文信息, McpTransportContext负责存储传输层的元数据，
         * Reactor Context负责在响应式调用链中传递这个对象，最终业务处理器通过exchange.transportContext()获取它
         * 它主要解决的问题是，如何让MCP的Tool、Resource、Prompt等业务处理器获取HTTP请求中的信息，同时避免业务处理器直接依赖HttpServletRequest
         * - 当前登录用户的信息
         * - 租户 ID
         * - 请求的 TraceId
         * - 已认证的身份和权限信息
         * - 自定义 HTTP Header
         */
        McpTransportContext transportContext = this.contextExtractor.extract(request);

        PrintWriter writer;
        AsyncContext asyncContext;
        try {
            // 设置响应内容的字符编码为UTF_8
            response.setCharacterEncoding(UTF_8);
            // 获取当前HTTP响应对应的字符输出流PrintWriter，后续服务端通过它向客户端发送消息
            // SSE场景需要在同一个HTTP响应中多次发送消息，因此需要将writer保存下来，供后续使用
            writer = response.getWriter();
            /**
             * 开启Servlet异步处理，使Servlet方法返回后，HTTP响应仍然可以继续使用
             *
             * 如果不执行startAsync,当doGet() 返回，请求处理结束,容器完成HTTP响应就会回收相关资源
             * 即使将 writer 保存到成员变量中，等请求处理结束后，也不能再合法地使用它发送消息。
             */
            asyncContext = request.startAsync();
            // 禁用Servlet异步请求超时，允许SSE流长期存在
            asyncContext.setTimeout(0);
        } catch (Exception e) {
            // Nothing has been written yet, so an error status can still be sent
            logger.error("Failed to start the GET stream for session {}: {}", sessionId, e.getMessage());
            response.sendError(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
            return;
        }

        HttpServletStreamableMcpSessionTransport sessionTransport = new HttpServletStreamableMcpSessionTransport(
                sessionId, asyncContext, writer);
        try {
            // Send headers as soon as the stream is open: even if the server doesn't send
            // data, the client will receive the headers
            /**
             * 添加ContentType:text/event-stream，添加请求头Cache-Control和X-Accel-Buffering
             * 将当前HTTP响应设置为SSE事件流，并立即将HTTP响应头发送给客户端，使客户端在收到第一条业务消息之前，就能确认SSE连接已经建立。
             *
             * 看着好像这里仅仅响应一个将HTTP响应头发送给客户端，后续没有发送任何数据给到客户端
             */
            HttpServletResponseUtils.prepareSseResponse(response);

            // Replay the messages the client missed while its stream was broken
            // 客户端最新的eventId，如果eventId不是最新的但是好像目前并没有实现补发逻辑
            String lastEventId = request.getHeader(HttpHeaders.LAST_EVENT_ID);
            if (lastEventId != null
                    && !this.tryReplayMissedMessages(session, lastEventId, sessionTransport, transportContext)) {
                // The replay failed and already closed the transport
                return;
            }

            // Establish the listening stream. Resumed streams are registered too, so
            // that the session keeps delivering messages to the reconnected client and
            // the async context is completed once the client goes away.
            /**
             * 将sessionTransport封装到McpStreamableServerSessionStream并注册到当前MCP会话中,如果存在旧的会释放的sessionTransport
             * 核心是将McpStreamableServerSessionStream设置到McpStreamableServerSession中的listeningStreamRef保存，便于后续服务端主动给客户端发送event
             */
            McpStreamableServerSession.McpStreamableServerSessionStream listeningStream = session
                    .listeningStream(sessionTransport);

            /**
             * 主要用于监听当前SSE连接的生命周期，当Servlet容器（例如 Tomcat）检测到异步请求完成、超时或者发生异常时，
             * 就会回调监听器，最终执行listeningStream.releaseTransport()释放对应的SSE连接
             */
            registerAsyncLifecycle(asyncContext, sessionId, listeningStream::releaseTransport);
        } catch (IOException e) {
            // Only flushing the headers throws IOException
            logger.debug("Failed to send the GET stream headers for session {}: {}", sessionId, e.getMessage());
            sessionTransport.close();
        } catch (Exception e) {
            logger.error("Failed to handle GET request for session {}: {}", sessionId, e.getMessage());
            sessionTransport.close();
        }
    }

    /**
     * Handles POST requests for incoming JSON-RPC messages from clients.
     *
     * @param request  The HTTP servlet request containing the JSON-RPC message
     * @param response The HTTP servlet response
     * @throws ServletException If a servlet-specific error occurs
     * @throws IOException      If an I/O error occurs
     *
     * Streamable HTTP 则允许客户端直接发送第一个 POST initialize 请求，无需提前建立 GET SSE 连接
     */
    @Override
    // HTTP 外层先校验路径、关闭状态、头和大小，再反序列化 JSON-RPC；初始化是无需已有会话 ID 的特殊分支。
    // Content-Length 预检查之外，readBody 继续约束实际读取字节，覆盖 chunked/长度未知的输入。
    protected void doPost(HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {

        /**
         * POST /mcp HTTP/1.1
         * Content-Type: application/json
         * Accept: application/json, text/event-stream
         */
        String requestURI = request.getRequestURI();
        // 当前代码使用endsWith判断路径，因此/app/mcp也可以匹配默认的/mcp
        if (!requestURI.endsWith(mcpEndpoint)) {
            // 响应code码404
            response.sendError(HttpServletResponse.SC_NOT_FOUND);
            return;
        }

        if (this.isClosing) {
            // 关闭返回503
            response.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Server is shutting down");
            return;
        }
        if (request.getContentLengthLong() > this.requestMaxSize) {
            // 响应code码413
            response.sendError(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
            return;
        }

        try {
            this.httpHeaderValidator.validate(new HttpServletHeaderAccessor(request));
        } catch (ServerTransportSecurityException e) {
            // 如果校验不通过返回code码403或412，如果是Origin校验不通过code码为403，如果是Host校验不通过code码为412
            response.sendError(e.getStatusCode(), e.getMessage());
            return;
        }

        List<String> badRequestErrors = new ArrayList<>();

        /**
         * POST请求需要包含：
         * Content-Type: application/json
         * Accept: application/json, text/event-stream
         *
         * 同一个 /mcp POST 接口，可能返回普通 JSON，也可能返回 SSE 流，所以这里要求客户端声明能够接收两种格式。
         * 另外还会调用 httpHeaderValidator.validate()，具体校验策略由构建 Provider 时传入的实现决定，默认是 NOOP
         */
        String accept = request.getHeader(ACCEPT);
        if (accept == null || !accept.contains(TEXT_EVENT_STREAM)) {
            badRequestErrors.add("text/event-stream required in Accept header");
        }
        if (accept == null || !accept.contains(APPLICATION_JSON)) {
            badRequestErrors.add("application/json required in Accept header");
        }

        if (!HttpServletRequestUtils.isJsonContentType(request.getContentType())) {
            // 响应code码为415
            this.responseError(response, HttpServletResponse.SC_UNSUPPORTED_MEDIA_TYPE,
                    McpError.builder(McpSchema.ErrorCodes.INVALID_REQUEST)
                            .message("Unsupported Media Type: Content-Type must be application/json")
                            .build());
            return;
        }

        // 提取传输上下文, 这个对象用于将 HTTP 层的信息传递给业务处理器, 默认是(serverRequest) -> McpTransportContext.EMPTY
        McpTransportContext transportContext = this.contextExtractor.extract(request);

        try {
            // 读取请求体，且请求体最大限制，默认为16M
            String body = HttpServletRequestUtils.readBody(request, this.requestMaxSize);
            // 根据请求体中的字段判断转换成具体类型的消息的record类
            McpSchema.JSONRPCMessage message = McpSchema.deserializeJsonRpcMessage(jsonMapper, body);

            // Handle initialization request
            if (message instanceof McpSchema.JSONRPCRequest jsonrpcRequest
                    && jsonrpcRequest.method().equals(McpSchema.METHOD_INITIALIZE)) {
                /**
                 * 如果请求类型是JSONRPCRequest，且请求方法为initialize
                 * {
                 *   "jsonrpc": "2.0",
                 *   "id": 1,
                 *   "method": "initialize",
                 *   "params": {
                 *     "protocolVersion": "2025-06-18",
                 *     "capabilities": {},
                 *     "clientInfo": {
                 *       "name": "demo-client",
                 *       "version": "1.0.0"
                 *     }
                 *   }
                 * }
                 */
                if (!badRequestErrors.isEmpty()) {
                    String combinedMessage = String.join("; ", badRequestErrors);
                    // 响应code码400
                    this.responseError(response, HttpServletResponse.SC_BAD_REQUEST,
                            McpError.builder(McpSchema.ErrorCodes.METHOD_NOT_FOUND).message(combinedMessage).build());
                    return;
                }

                McpSchema.InitializeRequest initializeRequest = jsonMapper.convertValue(jsonrpcRequest.params(),
                        new TypeRef<McpSchema.InitializeRequest>() {
                        });
                // 工厂只构建逻辑会话，初始化响应直接返回application/json，不需要先打开GET SSE。
                // 后续请求用返回的Header ID查sessions；与legacy SSE的URL查询参数机制不同。
                McpStreamableServerSession.McpStreamableServerSessionInit init = this.sessionFactory
                        .startSession(initializeRequest);
                // 将新的sessionId添加到activeSessions中
                this.markSessionActive(init.session().getId());
                // 添加sessionId与McpStreamableServerSession的映射关系
                this.sessions.put(init.session().getId(), init.session());

                /**
                 * 注意如果客户端通过POST请求initialize初始化的逻辑，这里是通过非流式响应的
                 */
                try {
                    McpSchema.InitializeResult initResult = init.initResult().block();
                    // 注意这里的ContentType设置的是application/json，表示通过非流式响应的
                    response.setContentType(APPLICATION_JSON);
                    response.setCharacterEncoding(UTF_8);
                    response.setHeader(HttpHeaders.MCP_SESSION_ID, init.session().getId());
                    // 设置响应code码为200
                    response.setStatus(HttpServletResponse.SC_OK);

                    String jsonResponse = jsonMapper
                            .writeValueAsString(McpSchema.JSONRPCResponse.result(jsonrpcRequest.id(), initResult));

                    // 获取当前HTTP响应对应的字符输出流PrintWriter，后续服务端通过它向客户端发送消息
                    PrintWriter writer = response.getWriter();
                    writer.write(jsonResponse);
                    writer.flush();
                    return;
                } catch (Exception e) {
                    logger.error("Failed to initialize session: {}", e.getMessage());
                    // 设置响应code码为500
                    this.responseError(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR,
                            McpError.builder(McpSchema.ErrorCodes.INTERNAL_ERROR)
                                    .message("Failed to initialize session: " + e.getMessage())
                                    .build());
                    return;
                }
            }
            // 从请求头中获取sessionId，注意这里传入的是上面METHOD_INITIALIZE逻辑中建立的sessionId
            String sessionId = request.getHeader(HttpHeaders.MCP_SESSION_ID);

            if (sessionId == null || sessionId.isBlank()) {
                badRequestErrors.add("Session ID required in mcp-session-id header");
            }

            if (!badRequestErrors.isEmpty()) {
                String combinedMessage = String.join("; ", badRequestErrors);
                this.responseError(response, HttpServletResponse.SC_BAD_REQUEST,
                        McpError.builder(McpSchema.ErrorCodes.METHOD_NOT_FOUND).message(combinedMessage).build());
                return;
            }
            // 从sessionId和McpStreamableServerSession映射关系中获取出initialize中创建的McpStreamableServerSession
            McpStreamableServerSession session = this.sessions.get(sessionId);

            if (session == null) {
                this.responseError(response, HttpServletResponse.SC_NOT_FOUND,
                        McpError.builder(McpSchema.ErrorCodes.INTERNAL_ERROR)
                                .message("Session not found: " + sessionId)
                                .build());
                return;
            }

            this.markSessionActive(sessionId);

            if (message instanceof McpSchema.JSONRPCResponse jsonrpcResponse) {
                // 如果消息类型是响应
                session.accept(jsonrpcResponse)
                        .contextWrite(ctx -> ctx.put(McpTransportContext.KEY, transportContext))
                        .block();
                response.setStatus(HttpServletResponse.SC_ACCEPTED);
            } else if (message instanceof McpSchema.JSONRPCNotification jsonrpcNotification) {
                //
                /**
                 * 如果消息类型是通知，完成initialize之后，客户端还会发送一条初始化完成通知notifications/initialized请求
                 */
                session.accept(jsonrpcNotification)
                        .contextWrite(ctx -> ctx.put(McpTransportContext.KEY, transportContext))
                        .block();
                response.setStatus(HttpServletResponse.SC_ACCEPTED);
            } else if (message instanceof McpSchema.JSONRPCRequest jsonrpcRequest) {
                /**
                 * POST /mcp HTTP/1.1
                 * Mcp-Session-Id: s-001
                 * Content-Type: application/json
                 * Accept: application/json, text/event-stream
                 *
                 * {
                 *   "jsonrpc": "2.0",
                 *   "method": "notifications/initialized"
                 * }
                 */
                // For streaming responses, we need to return SSE
                PrintWriter writer;
                AsyncContext asyncContext;
                try {
                    response.setCharacterEncoding(UTF_8);
                    // 获取当前HTTP响应对应的字符输出流PrintWriter，后续服务端通过它向客户端发送消息
                    writer = response.getWriter();
                    asyncContext = request.startAsync();
                    asyncContext.setTimeout(0);
                } catch (Exception e) {
                    // Nothing has been written yet, so an error status can still be sent
                    logger.error("Failed to start the request stream for session {}: {}", sessionId, e.getMessage());
                    response.sendError(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
                    return;
                }

                HttpServletStreamableMcpSessionTransport sessionTransport = new HttpServletStreamableMcpSessionTransport(
                        sessionId, asyncContext, writer);
                try {
                    // Send headers as soon as the stream is open: even if the server
                    // doesn't send
                    // data, the client will receive the headers
                    /**
                     * 添加ContentType:text/event-stream，添加请求头Cache-Control和X-Accel-Buffering
                     * 将当前HTTP响应设置为SSE事件流，并立即将HTTP响应头发送给客户端，使客户端在收到第一条业务消息之前，就能确认SSE连接已经建立。
                     */
                    HttpServletResponseUtils.prepareSseResponse(response);

                    // The listener is given the stream rather than its transport, so that
                    // the end of the connection detaches the stream from the session
                    // instead of only dropping the socket: a stream outliving its
                    // connection keeps the session looking busy and spares it from the
                    // sweeper
                    McpStreamableServerSession.McpStreamableServerSessionStream responseStream = session
                            .responseStream(sessionTransport);
                    // 需要注意的是如果链接关闭sessionId
                    registerAsyncLifecycle(asyncContext, sessionId, responseStream::releaseTransport);

                    // 根据请求的method调用对应的handler的handle方法获取响应结果，然后发送结果给客户端
                    responseStream.handle(jsonrpcRequest)
                            .contextWrite(ctx -> ctx.put(McpTransportContext.KEY, transportContext))
                            .block();
                } catch (IOException e) {
                    // Only flushing the headers throws IOException
                    logger.debug("Failed to send the request stream headers for session {}: {}", sessionId,
                            e.getMessage());
                    sessionTransport.close();
                } catch (Exception e) {
                    logger.error("Failed to handle request stream: {}", e.getMessage());
                    // The transport may already have completed the async context, when
                    // the failure comes from a message it could not send
                    sessionTransport.close();
                }
            } else {
                this.responseError(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR,
                        McpError.builder(McpSchema.ErrorCodes.INVALID_REQUEST).message("Unknown message type").build());
            }
        } catch (MaxSizeExceededException e) {
            response.sendError(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
        } catch (IllegalArgumentException | IOException e) {
            logger.error("Failed to deserialize message: {}", e.getMessage());
            this.responseError(response, HttpServletResponse.SC_BAD_REQUEST,
                    McpError.builder(McpSchema.ErrorCodes.INVALID_REQUEST)
                            .message("Invalid message format: " + e.getMessage())
                            .build());
        } catch (Exception e) {
            logger.error("Error handling message: {}", e.getMessage());
            try {
                this.responseError(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR,
                        McpError.builder(McpSchema.ErrorCodes.INTERNAL_ERROR)
                                .message("Error processing message: " + e.getMessage())
                                .build());
            } catch (IOException ex) {
                logger.error(FAILED_TO_SEND_ERROR_RESPONSE, ex.getMessage());
                response.sendError(HttpServletResponse.SC_INTERNAL_SERVER_ERROR, "Error processing message");
            }
        }
    }

    /**
     * Handles DELETE requests for session deletion.
     *
     * @param request  The HTTP servlet request
     * @param response The HTTP servlet response
     * @throws ServletException If a servlet-specific error occurs
     * @throws IOException      If an I/O error occurs
     */
    @Override
    // DELETE 结束逻辑会话：关闭全部连接、失败化等待响应的请求，再从 Provider 的会话表移除。
    // 这与客户端单条 SSE 连接断开时的 releaseTransport 语义不同。
    protected void doDelete(HttpServletRequest request, HttpServletResponse response)
            throws ServletException, IOException {

        String requestURI = request.getRequestURI();
        if (!requestURI.endsWith(mcpEndpoint)) {
            response.sendError(HttpServletResponse.SC_NOT_FOUND);
            return;
        }

        if (this.isClosing) {
            response.sendError(HttpServletResponse.SC_SERVICE_UNAVAILABLE, "Server is shutting down");
            return;
        }

        try {
            this.httpHeaderValidator.validate(new HttpServletHeaderAccessor(request));
        } catch (ServerTransportSecurityException e) {
            response.sendError(e.getStatusCode(), e.getMessage());
            return;
        }

        if (this.disallowDelete) {
            response.sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED);
            return;
        }

        McpTransportContext transportContext = this.contextExtractor.extract(request);

        if (request.getHeader(HttpHeaders.MCP_SESSION_ID) == null) {
            this.responseError(response, HttpServletResponse.SC_BAD_REQUEST,
                    McpError.builder(McpSchema.ErrorCodes.METHOD_NOT_FOUND)
                            .message("Session ID required in mcp-session-id header")
                            .build());
            return;
        }

        String sessionId = request.getHeader(HttpHeaders.MCP_SESSION_ID);
        McpStreamableServerSession session = this.sessions.get(sessionId);

        if (session == null) {
            response.sendError(HttpServletResponse.SC_NOT_FOUND);
            return;
        }

        try {
            session.delete().contextWrite(ctx -> ctx.put(McpTransportContext.KEY, transportContext)).block();
            this.sessions.remove(sessionId);
            response.setStatus(HttpServletResponse.SC_OK);
        } catch (Exception e) {
            logger.error("Failed to delete session {}: {}", sessionId, e.getMessage());
            try {
                this.responseError(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR,
                        McpError.builder(McpSchema.ErrorCodes.INTERNAL_ERROR).message(e.getMessage()).build());
            } catch (IOException ex) {
                logger.error(FAILED_TO_SEND_ERROR_RESPONSE, ex.getMessage());
                response.sendError(HttpServletResponse.SC_INTERNAL_SERVER_ERROR, "Error deleting session");
            }
        }
    }

    public void responseError(HttpServletResponse response, int httpCode, McpError mcpError) throws IOException {
        response.setContentType(APPLICATION_JSON);
        response.setCharacterEncoding(UTF_8);
        response.setStatus(httpCode);
        String jsonError = jsonMapper.writeValueAsString(mcpError);
        PrintWriter writer = response.getWriter();
        writer.write(jsonError);
        writer.flush();
        return;
    }

    /**
     * Sends an SSE event to a client with a specific ID.
     *
     * @param writer    The writer to send the event through
     * @param eventType The type of event (message or endpoint)
     * @param data      The event data
     * @param id        The event ID
     * @throws IOException If an error occurs while writing the event
     */
    private void sendEvent(PrintWriter writer, String eventType, String data, String id) throws IOException {
        /**
         * 客户端收到的 SSE 消息类似于：
         * id: 001
         * event: message
         * data: {"jsonrpc":"2.0","method":"notifications/tools/list_changed"}
         */
        if (id != null) {
            writer.write("id: " + id + "\n");
        }
        writer.write("event: " + eventType + "\n");
        writer.write("data: " + data + "\n\n");
        // 刷新响应缓冲区，使当前消息能够及时发送，同时允许后续继续写入数据
        writer.flush();

        if (writer.checkError()) {
            throw new IOException("Client disconnected");
        }
    }

    /**
     * Cleans up resources when the servlet is being destroyed.
     * <p>
     * This method ensures a graceful shutdown by closing all client connections before
     * calling the parent's destroy method.
     */
    @Override
    public void destroy() {
        closeGracefully().block();
        super.destroy();
    }

    /**
     * Replays the messages the client missed while its SSE stream was broken.
     *
     * @param session          the session the client is resuming
     * @param lastEventId      the ID of the last event received by the client
     * @param sessionTransport the transport of the resumed SSE stream
     * @param transportContext the context extracted from the request
     * @return {@code true} if the replay completed, {@code false} if it failed, in which
     * case the transport has been closed
     */
    private static boolean tryReplayMissedMessages(McpStreamableServerSession session, String lastEventId,
                                                   McpStreamableServerTransport sessionTransport, McpTransportContext transportContext) {
        try {
            for (McpSchema.JSONRPCMessage message : session.replay(lastEventId)
                    .contextWrite(ctx -> ctx.put(McpTransportContext.KEY, transportContext))
                    .toIterable()) {
                sessionTransport.sendMessage(message)
                        .contextWrite(ctx -> ctx.put(McpTransportContext.KEY, transportContext))
                        .block();
            }
            return true;
        } catch (Exception e) {
            logger.error("Failed to replay messages for session {}: {}", session.getId(), e.getMessage());
            sessionTransport.close();
            return false;
        }
    }

    /**
     * Registers a listener releasing the SSE stream carried by the given asynchronous
     * request once the container is done with it, whether the client went away, the
     * request timed out or it errored. Without this, the connection is left open, holding
     * on to a socket and a container thread, until the process restarts.
     *
     * @param asyncContext    the asynchronous context of the SSE request
     * @param sessionId       the session the stream belongs to
     * @param onConnectionEnd the action releasing the stream
     */
    private static void registerAsyncLifecycle(AsyncContext asyncContext, String sessionId, Runnable onConnectionEnd) {
        // 监听请求完成、超时、异常等事件，执行McpStreamableServerSessionStream的releaseTransport方法释放对应的SSE流
        // 结束一条 SSE 流并不意味着整个 MCP 逻辑会话也被销毁，客户端仍然可以使用已有的 Mcp-Session-Id 重新建立连接。
        asyncContext.addListener(new AsyncListener() {
            @Override
            public void onComplete(AsyncEvent event) throws IOException {
                logger.debug("SSE connection completed for session: {}", sessionId);
                // 执行McpStreamableServerSessionStream的releaseTransport方法释放对应的SSE流
                onConnectionEnd.run();
            }

            @Override
            public void onTimeout(AsyncEvent event) throws IOException {
                logger.debug("SSE connection timed out for session: {}", sessionId);
                // 执行McpStreamableServerSessionStream的releaseTransport方法释放对应的SSE流
                onConnectionEnd.run();
            }

            @Override
            public void onError(AsyncEvent event) throws IOException {
                logger.debug("SSE connection error for session: {}", sessionId);
                // 执行McpStreamableServerSessionStream的releaseTransport方法释放对应的SSE流
                onConnectionEnd.run();
            }

            @Override
            public void onStartAsync(AsyncEvent event) throws IOException {
                // No action needed
            }
        });
    }

    /**
     * Implementation of McpStreamableServerTransport for HttpServlet SSE sessions. This
     * class handles the transport-level communication for a specific client session.
     *
     * <p>
     * This class is thread-safe and uses a ReentrantLock to synchronize access to the
     * underlying PrintWriter to prevent race conditions when multiple threads attempt to
     * send messages concurrently.
     */
    private class HttpServletStreamableMcpSessionTransport implements McpStreamableServerTransport {

        private final String sessionId;

        private final AsyncContext asyncContext;

        private final PrintWriter writer;

        private volatile boolean closed = false;

        private final ReentrantLock lock = new ReentrantLock();

        /**
         * Creates a new session transport with the specified ID and SSE writer.
         *
         * @param sessionId    The unique identifier for this session
         * @param asyncContext The async context for the session
         * @param writer       The writer for sending server events to the client
         */
        HttpServletStreamableMcpSessionTransport(String sessionId, AsyncContext asyncContext, PrintWriter writer) {
            this.sessionId = sessionId;
            this.asyncContext = asyncContext;
            this.writer = writer;
            logger.debug("Streamable session transport {} initialized with SSE writer", sessionId);
        }

        /**
         * Sends a JSON-RPC message to the client through the SSE connection.
         *
         * @param message The JSON-RPC message to send
         * @return A Mono that completes when the message has been sent
         */
        @Override
        public Mono<Void> sendMessage(McpSchema.JSONRPCMessage message) {
            // 通过writer往客户端流式写Event数据
            return sendMessage(message, null);
        }

        /**
         * Sends a JSON-RPC message to the client through the SSE connection with a
         * specific message ID.
         *
         * @param message   The JSON-RPC message to send
         * @param messageId The message ID for SSE event identification
         * @return A Mono that completes when the message has been sent
         */
        @Override
        public Mono<Void> sendMessage(McpSchema.JSONRPCMessage message, String messageId) {
            return Mono.fromRunnable(() -> {
                if (this.closed) {
                    logger.debug("Attempted to send message to closed session: {}", this.sessionId);
                    return;
                }

                lock.lock();
                try {
                    if (this.closed) {
                        logger.debug("Session {} was closed during message send attempt", this.sessionId);
                        return;
                    }

                    String jsonText = jsonMapper.writeValueAsString(message);
                    // 通过writer往客户端流式写Event数据
                    HttpServletStreamableServerTransportProvider.this.sendEvent(writer, MESSAGE_EVENT_TYPE, jsonText,
                            messageId != null ? messageId : this.sessionId);
                    logger.debug("Message sent to session {} with ID {}", this.sessionId, messageId);
                } catch (Exception e) {
                    // The connection is gone, the session is not: the client may come
                    // back for it, and the sweeper reclaims it if it never does
                    logger.error("Failed to send message to session {}: {}", this.sessionId, e.getMessage());
                    this.close();
                    // Surfaced to the caller rather than swallowed: whoever is writing to
                    // this stream has to learn that it no longer leads anywhere, or it
                    // keeps producing messages for a client which is gone. A request
                    // being streamed a response would never finish, holding on to the
                    // container thread which has to be given back before the end of the
                    // connection can be acted upon.
                    throw new McpTransportException("Failed to send message to session " + this.sessionId, e);
                } finally {
                    lock.unlock();
                }
            });
        }

        /**
         * Converts data from one type to another using the configured JsonMapper.
         *
         * @param data    The source data object to convert
         * @param typeRef The target type reference
         * @param <T>     The target type
         * @return The converted object of type T
         */
        @Override
        public <T> T unmarshalFrom(Object data, TypeRef<T> typeRef) {
            return jsonMapper.convertValue(data, typeRef);
        }

        /**
         * Initiates a graceful shutdown of the transport.
         *
         * @return A Mono that completes when the shutdown is complete
         */
        @Override
        public Mono<Void> closeGracefully() {
            return Mono.fromRunnable(() -> {
                HttpServletStreamableMcpSessionTransport.this.close();
            });
        }

        /**
         * Closes the transport immediately.
         */
        @Override
        public void close() {
            lock.lock();
            try {
                if (this.closed) {
                    logger.debug("Session transport {} already closed", this.sessionId);
                    return;
                }

                this.closed = true;
                this.asyncContext.complete();
                logger.debug("Successfully completed async context for session {}", sessionId);
            } catch (Exception e) {
                logger.warn("Failed to complete async context for session {}: {}", sessionId, e.getMessage());
            } finally {
                lock.unlock();
            }
        }

    }

    @Override
    public List<String> protocolVersions() {
        return List.of(ProtocolVersions.MCP_2025_03_26, ProtocolVersions.MCP_2025_06_18,
                ProtocolVersions.MCP_2025_11_25);
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builder for creating instances of
     * {@link HttpServletStreamableServerTransportProvider}.
     */
    public static class Builder {

        private McpJsonMapper jsonMapper;

        private String mcpEndpoint = "/mcp";

        private boolean disallowDelete = false;

        private McpTransportContextExtractor<HttpServletRequest> contextExtractor = (
                serverRequest) -> McpTransportContext.EMPTY;
        // 默认30分钟
        private Duration keepAliveInterval = Duration.ofMinutes(30);

        private ServerHttpHeaderValidator httpHeaderValidator = ServerHttpHeaderValidator.NOOP;

        private int requestMaxSize = DEFAULT_REQUEST_MAX_SIZE;

        // 默认每 30 分钟执行一次周期性扫描
        private Duration sessionSweepInterval = Duration.ofMinutes(30);

        /**
         * Sets the JsonMapper to use for JSON serialization/deserialization of MCP
         * messages.
         *
         * @param jsonMapper The JsonMapper instance. Must not be null.
         * @return this builder instance
         * @throws IllegalArgumentException if JsonMapper is null
         */
        public Builder jsonMapper(McpJsonMapper jsonMapper) {
            Assert.notNull(jsonMapper, "JsonMapper must not be null");
            this.jsonMapper = jsonMapper;
            return this;
        }

        /**
         * Sets the endpoint URI where clients should send their JSON-RPC messages.
         *
         * @param mcpEndpoint The MCP endpoint URI. Must not be null.
         * @return this builder instance
         * @throws IllegalArgumentException if mcpEndpoint is null
         */
        public Builder mcpEndpoint(String mcpEndpoint) {
            Assert.notNull(mcpEndpoint, "MCP endpoint must not be null");
            // 如果没有设置就是/mcp
            this.mcpEndpoint = mcpEndpoint;
            return this;
        }

        /**
         * Sets whether to disallow DELETE requests on the endpoint.
         *
         * @param disallowDelete true to disallow DELETE requests, false otherwise
         * @return this builder instance
         */
        public Builder disallowDelete(boolean disallowDelete) {
            this.disallowDelete = disallowDelete;
            return this;
        }

        /**
         * Sets the context extractor for extracting transport context from the request.
         *
         * @param contextExtractor The context extractor to use. Must not be null.
         * @return this builder instance
         * @throws IllegalArgumentException if contextExtractor is null
         */
        public Builder contextExtractor(McpTransportContextExtractor<HttpServletRequest> contextExtractor) {
            Assert.notNull(contextExtractor, "Context extractor must not be null");
            this.contextExtractor = contextExtractor;
            return this;
        }

        /**
         * Sets the keep-alive interval for the transport. If set, a keep-alive scheduler
         * will be activated to periodically ping active sessions.
         *
         * @param keepAliveInterval The interval for keep-alive pings. If null, no
         *                          keep-alive will be scheduled. Defaults to 30 minutes.
         * @return this builder instance
         */
        public Builder keepAliveInterval(Duration keepAliveInterval) {
            this.keepAliveInterval = keepAliveInterval;
            return this;
        }

        /**
         * Sets the security validator for validating HTTP requests.
         *
         * @param securityValidator The security validator to use. Must not be null.
         * @return this builder instance
         * @throws IllegalArgumentException if securityValidator is null
         * @deprecated Use {@link #httpHeaderValidator(ServerHttpHeaderValidator)}
         * instead.
         */
        @Deprecated
        public Builder securityValidator(ServerTransportSecurityValidator securityValidator) {
            Assert.notNull(securityValidator, "Security validator must not be null");
            this.httpHeaderValidator = ServerTransportSecurityValidator.toHttpHeaderValidator(securityValidator);
            return this;
        }

        /**
         * Sets the HTTP header validator for validating HTTP requests.
         *
         * @param httpHeaderValidator The HTTP header validator to use. Must not be null.
         * @return this builder instance
         * @throws IllegalArgumentException if httpHeaderValidator is null
         */
        public Builder httpHeaderValidator(ServerHttpHeaderValidator httpHeaderValidator) {
            Assert.notNull(httpHeaderValidator, "HTTP header validator must not be null");
            this.httpHeaderValidator = httpHeaderValidator;
            return this;
        }

        /**
         * Sets the maximum size, in bytes, of a single request body accepted by this
         * transport. Requests whose body exceeds this size are rejected with a 413
         * (Payload Too Large) response. Defaults to 16 MiB if not set.
         *
         * @param requestMaxSize The maximum request body size, in bytes. Must be
         *                       positive.
         * @return this builder instance
         */
        public Builder maxRequestSize(int requestMaxSize) {
            this.requestMaxSize = requestMaxSize;
            return this;
        }

        /**
         * Sets the interval at which idle sessions are evicted. A session is idle once it
         * holds no open stream and has received no request for a full interval, which is
         * how a session whose client went away without deleting it looks. Nothing else
         * reclaims those sessions, as the protocol lets a client reconnect to a session
         * it has been disconnected from.
         *
         * @param sessionSweepInterval The interval between two sweeps. If null, no
         *                             sweeping will be scheduled and sessions are kept until they are deleted or the
         *                             server shuts down. Defaults to 30 minutes.
         * @return this builder instance
         */
        public Builder sessionSweepInterval(Duration sessionSweepInterval) {
            this.sessionSweepInterval = sessionSweepInterval;
            return this;
        }

        /**
         * Builds a new instance of {@link HttpServletStreamableServerTransportProvider}
         * with the configured settings.
         *
         * @return A new HttpServletStreamableServerTransportProvider instance
         * @throws IllegalStateException if required parameters are not set
         */
        public HttpServletStreamableServerTransportProvider build() {
            Assert.notNull(this.mcpEndpoint, "MCP endpoint must be set");
            return new HttpServletStreamableServerTransportProvider(
                    jsonMapper == null ? McpJsonDefaults.getMapper() : jsonMapper, mcpEndpoint, disallowDelete,
                    contextExtractor, keepAliveInterval, httpHeaderValidator, requestMaxSize, sessionSweepInterval);
        }

    }

}
