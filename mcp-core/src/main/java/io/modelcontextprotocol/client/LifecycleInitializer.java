/*
 * Copyright 2024-2025 the original author or authors.
 */

package io.modelcontextprotocol.client;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import io.modelcontextprotocol.spec.McpClientSession;
import io.modelcontextprotocol.spec.McpError;
import io.modelcontextprotocol.spec.McpSchema;
import io.modelcontextprotocol.spec.McpTransportSessionNotFoundException;
import io.modelcontextprotocol.util.Assert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.util.context.ContextView;

/**
 * <b>Handles the protocol initialization phase between client and server</b>
 *
 * <p>
 * The initialization phase MUST be the first interaction between client and server.
 * During this phase, the client and server perform the following operations:
 * <ul>
 * <li>Establish protocol version compatibility</li>
 * <li>Exchange and negotiate capabilities</li>
 * <li>Share implementation details</li>
 * </ul>
 *
 * <b>Client Initialization Process</b>
 * <p>
 * The client MUST initiate this phase by sending an initialize request containing:
 * <ul>
 * <li>Protocol version supported</li>
 * <li>Client capabilities</li>
 * <li>Client implementation information</li>
 * </ul>
 *
 * <p>
 * After successful initialization, the client MUST send an initialized notification to
 * indicate it is ready to begin normal operations.
 *
 * <b>Server Response</b>
 * <p>
 * The server MUST respond with its own capabilities and information.
 *
 * <b>Protocol Version Negotiation</b>
 * <p>
 * In the initialize request, the client MUST send a protocol version it supports. This
 * SHOULD be the latest version supported by the client.
 *
 * <p>
 * If the server supports the requested protocol version, it MUST respond with the same
 * version. Otherwise, the server MUST respond with another protocol version it supports.
 * This SHOULD be the latest version supported by the server.
 *
 * <p>
 * If the client does not support the version in the server's response, it SHOULD
 * disconnect.
 *
 * <b>Request Restrictions</b>
 * <p>
 * <strong>Important:</strong> The following restrictions apply during initialization:
 * <ul>
 * <li>The client SHOULD NOT send requests other than pings before the server has
 * responded to the initialize request</li>
 * <li>The server SHOULD NOT send requests other than pings and logging before receiving
 * the initialized notification</li>
 * </ul>
 */
// 中文导读：本类将“尚未初始化 / 正在初始化 / 已得到结果”收敛到一个原子引用。
// 每轮 DefaultInitialization 绑定自己的会话、结果缓存及一次性完成信号；业务调用通过
// withInitialization 共享这一轮握手，而不是每次操作重新发 initialize。
class LifecycleInitializer {

    private static final Logger logger = LoggerFactory.getLogger(LifecycleInitializer.class);

    /**
     * The MCP session supplier that manages bidirectional JSON-RPC communication between
     * clients and servers.
     */
    private final Function<ContextView, McpClientSession> sessionSupplier;

    private final McpSchema.ClientCapabilities clientCapabilities;

    private final McpSchema.Implementation clientInfo;

    private List<String> protocolVersions;

    private final AtomicReference<DefaultInitialization> initializationRef = new AtomicReference<>();

    /**
     * The max timeout to await for the client-server connection to be initialized.
     */
    private final Duration initializationTimeout;

    /**
     * Post-initialization hook to perform additional operations after every successful
     * initialization.
     */
    private final Function<Initialization, Mono<Void>> postInitializationHook;

    public LifecycleInitializer(McpSchema.ClientCapabilities clientCapabilities, McpSchema.Implementation clientInfo,
                                List<String> protocolVersions, Duration initializationTimeout,
                                Function<ContextView, McpClientSession> sessionSupplier,
                                Function<Initialization, Mono<Void>> postInitializationHook) {

        Assert.notNull(sessionSupplier, "Session supplier must not be null");
        Assert.notNull(clientCapabilities, "Client capabilities must not be null");
        Assert.notNull(clientInfo, "Client info must not be null");
        Assert.notEmpty(protocolVersions, "Protocol versions must not be empty");
        Assert.notNull(initializationTimeout, "Initialization timeout must not be null");
        Assert.notNull(postInitializationHook, "Post-initialization hook must not be null");
        // 默认为：ctx -> new McpClientSession(requestTimeout, transport, requestHandlers, notificationHandlers, con -> con.contextWrite(ctx))
        this.sessionSupplier = sessionSupplier;
        this.clientCapabilities = clientCapabilities;
        this.clientInfo = clientInfo;
        this.protocolVersions = Collections.unmodifiableList(new ArrayList<>(protocolVersions));
        this.initializationTimeout = initializationTimeout;
        this.postInitializationHook = postInitializationHook;
    }

    /**
     * This method is package-private and used for test only. Should not be called by user
     * code.
     *
     * @param protocolVersions the Client supported protocol versions.
     */
    void setProtocolVersions(List<String> protocolVersions) {
        this.protocolVersions = protocolVersions;
    }

    /**
     * Represents the initialization state of the MCP client.
     */
    interface Initialization {

        /**
         * Returns the MCP client session that is used to communicate with the server.
         * This session is established during the initialization process and is used for
         * sending requests and notifications.
         *
         * @return The MCP client session
         */
        McpClientSession mcpSession();

        /**
         * Returns the result of the MCP initialization process. This result contains
         * information about the protocol version, capabilities, server info, and
         * instructions provided by the server during the initialization phase.
         *
         * @return The result of the MCP initialization process
         */
        McpSchema.InitializeResult initializeResult();

    }

    private static class DefaultInitialization implements Initialization {

        /**
         * A sink that emits the result of the MCP initialization process. It allows
         * subscribers to wait for the initialization to complete.
         */
        private final Sinks.One<McpSchema.InitializeResult> initSink;

        /**
         * Holds the result of the MCP initialization process. It is used to cache the
         * result for future requests.
         */
        private final AtomicReference<McpSchema.InitializeResult> result;

        /**
         * Holds the MCP client session that is used to communicate with the server. It is
         * set during the initialization process and used for sending requests and
         * notifications.
         */
        private final AtomicReference<McpClientSession> mcpClientSession;

        private DefaultInitialization() {
            // 创建一个可以由外部主动设置结果、只允许成功完成一次、支持多个订阅者共享结果的响应式对象
            this.initSink = Sinks.one();
            this.result = new AtomicReference<>();
            this.mcpClientSession = new AtomicReference<>();
        }

        // ---------------------------------------------------
        // Public access for mcpSession and initializeResult because they are
        // used in by the McpAsyncClient.
        // ----------------------------------------------------
        public McpClientSession mcpSession() {
            return this.mcpClientSession.get();
        }

        public McpSchema.InitializeResult initializeResult() {
            return this.result.get();
        }

        // ---------------------------------------------------
        // Private accessors used internally by the LifecycleInitializer to set the MCP
        // client session and complete the initialization process.
        // ---------------------------------------------------
        private void setMcpClientSession(McpClientSession mcpClientSession) {
            this.mcpClientSession.set(mcpClientSession);
        }

        private Mono<McpSchema.InitializeResult> await() {
            /**
             * initSink是Sinks.One<InitializeResult>会存在以下三种状态：
             * - 正在初始化中：initSink还没emit，请求B挂起等待；等A的doInitialize执行完initialization.complete(result)或initialization.error(ex)时，
             * B和A一起拿到同一份结果/异常，避免并发重复握手
             * - 已经初始化成功：initSink已经emitValue过，订阅后立刻发出缓存的InitializeResult（不会再等、也不会再发initialize），直接进入.flatMap执行业务操作。
             * - 上一轮刚失败：B立刻收到同一个失败信号，进入onErrorResume包装异常返回。
             */
            return this.initSink.asMono();
        }

        private void complete(McpSchema.InitializeResult initializeResult) {
            // inform all the subscribers waiting for the initialization
            this.initSink.emitValue(initializeResult, Sinks.EmitFailureHandler.FAIL_FAST);
        }

        private void cacheResult(McpSchema.InitializeResult initializeResult) {
            // first ensure the result is cached
            this.result.set(initializeResult);
        }

        private void error(Throwable t) {
            this.initSink.emitError(t, Sinks.EmitFailureHandler.FAIL_FAST);
        }

        private void close() {
            this.mcpSession().close();
        }

        private Mono<Void> closeGracefully() {
            return this.mcpSession().closeGracefully();
        }

    }

    public boolean isInitialized() {
        return this.currentInitializationResult() != null;
    }

    public McpSchema.InitializeResult currentInitializationResult() {
        DefaultInitialization current = this.initializationRef.get();
        McpSchema.InitializeResult initializeResult = current != null ? current.result.get() : null;
        return initializeResult;
    }

    /**
     * Hook to handle exceptions that occur during the MCP transport session.
     * <p>
     * If the exception is a {@link McpTransportSessionNotFoundException}, it indicates
     * that the session was not found, and we should re-initialize the client.
     * </p>
     *
     * @param t The exception to handle
     */
    public void handleException(Throwable t) {
        // 只对“服务端已不认识传输会话”重建协议初始化；普通网络错误不会在此统一重试。
        // 关闭旧会话使其等待中的请求失败，再主动订阅一个空业务操作来触发新握手。这不表示原先失败的工具调用会自动重放。
        if (t instanceof McpTransportSessionNotFoundException) {
            DefaultInitialization previous = this.initializationRef.getAndSet(null);
            if (previous != null) {
                previous.close();
            }
            // Providing an empty operation since we are only interested in triggering
            // the implicit initialization step.
            this.withInitialization("re-initializing", result -> Mono.empty()).subscribe();
        }
    }

    /**
     * Utility method to ensure the initialization is established before executing an
     * operation.
     *
     * @param <T>        The type of the result Mono
     * @param actionName The action to perform when the client is initialized
     * @param operation  The operation to execute when the client is initialized
     * @return A Mono that completes with the result of the operation
     */
    public <T> Mono<T> withInitialization(String actionName, Function<Initialization, Mono<T>> operation) {
        // deferContextual将选举初始化者推迟到订阅：第一个成功放入newInit的订阅者
        // 执行doInitialize其他订阅者等待同一个initSink。这里并未为握手创建专属线程。
        return Mono.deferContextual(ctx -> {
            DefaultInitialization newInit = new DefaultInitialization();
            // 将创建的DefaultInitialization设置到initializationRef中，并获取之前的值
            // 是“如果当前是null，就放进newInit并返回null；否则不覆盖，原样返回已经存在的那个对象”。
            DefaultInitialization previous = this.initializationRef.compareAndExchange(null, newInit);
            // 如果previous为null表示需要被初始化
            boolean needsToInitialize = previous == null;
            logger.debug(needsToInitialize ? "Initialization process started" : "Joining previous initialization");

            /**
             * doInitialize中会先通过Post发送initialize请求，收到响应后通过通过Post发送notifications/initialized请求
             *
             * 如果previous不为null，previous会存在以下三种状态：
             * - 正在初始化中：initSink还没emit，请求B挂起等待；等A的doInitialize执行完initialization.complete(result)或initialization.error(ex)时，
             * B和A一起拿到同一份结果/异常，避免并发重复握手
             * - 已经初始化成功：initSink已经emitValue过，订阅后立刻发出缓存的InitializeResult（不会再等、也不会再发initialize），直接进入.flatMap执行业务操作。
             * - 上一轮刚失败：B立刻收到同一个失败信号，进入onErrorResume包装异常返回。
             */
            Mono<McpSchema.InitializeResult> initializationJob = needsToInitialize
                    ? this.doInitialize(newInit, this.postInitializationHook, ctx) : previous.await();
            // 注意这里是执行的this.initializationRef.get()来获取初始化的结果
            return initializationJob.map(initializeResult -> this.initializationRef.get())
                    // 超时覆盖初始化及其后置钩子，不包含下面 flatMap 中的业务操作。
                    // 业务 RPC 另由 McpClientSession 的 requestTimeout 约束。
                    .timeout(this.initializationTimeout)
                    .onErrorResume(ex -> {
                        /**
                         * 为什么onErrorResume里写的是compareAndSet(newInit,null)而不是previous, 因为：
                         * 如果是发起者previous==null：initializationRef里存的就是newInit，失败/超时时它会把引用清回null，好让下次调用能重新发起握手。
                         * 如果是等待者previous!=null：newInit从没存进去过，所以compareAndSet(newInit,null)是个安全的空操作——防止等待者误把另一轮正在进行的新初始化给清掉。
                         */
                        this.initializationRef.compareAndSet(newInit, null);
                        return Mono.error(new RuntimeException("Client failed to initialize " + actionName, ex));
                    }).flatMap(res -> operation.apply(res)
                            // 将protocolVersion设置到山下文中
                            .contextWrite(c -> c.put(McpAsyncClient.NEGOTIATED_PROTOCOL_VERSION, res.initializeResult().protocolVersion())));
        });
    }

    private Mono<McpSchema.InitializeResult> doInitialize(DefaultInitialization initialization,
                                                          Function<Initialization, Mono<Void>> postInitOperation, ContextView ctx) {
        /**
         * 在McpAsyncClient构造方法中设置的sessionSupplier
         * sessionSupplier为：ctx -> new McpClientSession(requestTimeout, transport, requestHandlers, notificationHandlers, con -> con.contextWrite(ctx))
         * 创建 McpClientSession 时会订阅 transport.connect；连接建立与协议 initialize 是两步，具体传输负责处理连接就绪前的发送。
         */
        initialization.setMcpClientSession(this.sessionSupplier.apply(ctx));
        // 获取McpClientSession
        McpClientSession mcpClientSession = initialization.mcpSession();

        String latestVersion = this.protocolVersions.get(this.protocolVersions.size() - 1);
        // 支持列表来自 transport，使用列表最后一项作为本轮首选版本。
        // 服务端可以选择列表中的其他版本，下面检查的是“是否支持”，而不是必须相等。

        McpSchema.InitializeRequest initializeRequest = McpSchema.InitializeRequest
                .builder(latestVersion, this.clientCapabilities, this.clientInfo)
                .build();
        // 通过Post发送initialize请求
        Mono<McpSchema.InitializeResult> result = mcpClientSession.sendRequest(McpSchema.METHOD_INITIALIZE,
                initializeRequest, McpAsyncClient.INITIALIZE_RESULT_TYPE_REF);

        return result.flatMap(initializeResult -> {
            logger.info("Server response with Protocol: {}, Capabilities: {}, Info: {} and Instructions {}",
                    initializeResult.protocolVersion(), initializeResult.capabilities(), initializeResult.serverInfo(),
                    initializeResult.instructions());

            // 如果协议不匹配直接返回异常
            if (!this.protocolVersions.contains(initializeResult.protocolVersion())) {
                return Mono.error(McpError.builder(-32602)
                        .message("Unsupported protocol version")
                        .data("Unsupported protocol version from the server: " + initializeResult.protocolVersion())
                        .build());
            }
            // 通过Post发送notifications/initialized请求，注意这里是发送的Notification通知, 服务端响应的是一个空的结果
            return mcpClientSession.sendNotification(McpSchema.METHOD_NOTIFICATION_INITIALIZED, null)
                    .contextWrite(c -> c.put(McpAsyncClient.NEGOTIATED_PROTOCOL_VERSION, initializeResult.protocolVersion()))
                    .thenReturn(initializeResult);
        }).flatMap(initializeResult -> {
            // 先缓存结果供后置钩子读取，再完成钩子，最后通过 complete 放行等待者。
            // 因此 currentInitializationResult 有值与所有后置工作完成并非同一个时间点。
            initialization.cacheResult(initializeResult);
            // 这里如果业务没有自定义一般来说只打印一个日志或者不执行任何内容
            return postInitOperation.apply(initialization).thenReturn(initializeResult);
        }).doOnNext(initialization::complete).onErrorResume(ex -> {
            initialization.error(ex);
            return Mono.error(ex);
        });
    }

    /**
     * Closes the current initialization if it exists.
     */
    public void close() {
        DefaultInitialization current = this.initializationRef.getAndSet(null);
        if (current != null) {
            current.close();
        }
    }

    /**
     * Gracefully closes the current initialization if it exists.
     *
     * @return A Mono that completes when the connection is closed
     */
    public Mono<?> closeGracefully() {
        return Mono.defer(() -> {
            DefaultInitialization current = this.initializationRef.getAndSet(null);
            Mono<?> sessionClose = current != null ? current.closeGracefully() : Mono.empty();
            return sessionClose;
        });
    }

}