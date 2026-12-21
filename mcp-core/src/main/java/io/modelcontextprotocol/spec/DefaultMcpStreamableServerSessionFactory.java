/*
 * Copyright 2024-2025 the original author or authors.
 */

package io.modelcontextprotocol.spec;

import io.modelcontextprotocol.json.schema.JsonSchemaValidator;
import io.modelcontextprotocol.server.McpNotificationHandler;
import io.modelcontextprotocol.server.McpRequestHandler;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

import reactor.core.publisher.Mono;

/**
 * A default implementation of {@link McpStreamableServerSession.Factory}.
 *
 * @author Dariusz Jędrzejczyk
 */
public class DefaultMcpStreamableServerSessionFactory implements McpStreamableServerSession.Factory {

	Duration requestTimeout;

	McpStreamableServerSession.InitRequestHandler initRequestHandler;

	Map<String, McpRequestHandler<?>> requestHandlers;

	Map<String, McpNotificationHandler> notificationHandlers;

	private final Function<String, Mono<Void>> onClose;

	private final JsonSchemaValidator jsonSchemaValidator;

	/**
	 * Constructs an instance.
	 * @param requestTimeout timeout for requests
	 * @param initRequestHandler initialization request handler
	 * @param requestHandlers map of MCP request handlers keyed by method name
	 * @param notificationHandlers map of MCP notification handlers keyed by method name
	 * @param onClose reactive callback invoked with the session ID when a session is
	 * closed
	 * @param jsonSchemaValidator optional validator threaded to sessions user-provided
	 * schema validation
	 */
	public DefaultMcpStreamableServerSessionFactory(Duration requestTimeout,
			McpStreamableServerSession.InitRequestHandler initRequestHandler,
			Map<String, McpRequestHandler<?>> requestHandlers, Map<String, McpNotificationHandler> notificationHandlers,
			Function<String, Mono<Void>> onClose, JsonSchemaValidator jsonSchemaValidator) {
		// requestTimeout请求超时时间默认为10s,异步默认是10小时
		this.requestTimeout = requestTimeout;
		// 就是McpAsyncServer中的asyncInitializeRequestHandler方法
		this.initRequestHandler = initRequestHandler;
		// 注册保存是根据服务端的配置判断添加的各种路由信息
		this.requestHandlers = requestHandlers;
		this.notificationHandlers = notificationHandlers;
		this.onClose = onClose;
		this.jsonSchemaValidator = jsonSchemaValidator;
	}

	/**
	 * Constructs an instance.
	 * @param requestTimeout timeout for requests
	 * @param initRequestHandler initialization request handler
	 * @param requestHandlers map of MCP request handlers keyed by method name
	 * @param notificationHandlers map of MCP notification handlers keyed by method name
	 * @param onClose reactive callback invoked with the session ID when a session is
	 * closed
	 */
	public DefaultMcpStreamableServerSessionFactory(Duration requestTimeout,
			McpStreamableServerSession.InitRequestHandler initRequestHandler,
			Map<String, McpRequestHandler<?>> requestHandlers, Map<String, McpNotificationHandler> notificationHandlers,
			Function<String, Mono<Void>> onClose) {
		this(requestTimeout, initRequestHandler, requestHandlers, notificationHandlers, onClose, null);
	}

	/**
	 * Constructs an instance.
	 * @param requestTimeout timeout for requests
	 * @param initRequestHandler initialization request handler
	 * @param requestHandlers map of MCP request handlers keyed by method name
	 * @param notificationHandlers map of MCP notification handlers keyed by method name
	 * @deprecated Use
	 * {@link #DefaultMcpStreamableServerSessionFactory(Duration, McpStreamableServerSession.InitRequestHandler, Map, Map, Function)}
	 * instead
	 */
	@Deprecated
	public DefaultMcpStreamableServerSessionFactory(Duration requestTimeout,
			McpStreamableServerSession.InitRequestHandler initRequestHandler,
			Map<String, McpRequestHandler<?>> requestHandlers,
			Map<String, McpNotificationHandler> notificationHandlers) {
		this(requestTimeout, initRequestHandler, requestHandlers, notificationHandlers, sessionId -> Mono.empty());
	}

	@Override
	// 初始化分两部分返回：立即创建逻辑会话和 ID；协商结果保留为 Mono，由 HTTP 层订阅并写回初始化 POST。
	// 此时尚无 SSE 连接；onClose 捕获同一个 ID，供服务器清理该会话对应的业务订阅。
	public McpStreamableServerSession.McpStreamableServerSessionInit startSession(
			McpSchema.InitializeRequest initializeRequest) {
		// 生成一个uuid作为sessionId
		String sessionId = UUID.randomUUID().toString();
		return new McpStreamableServerSession.McpStreamableServerSessionInit(
				new McpStreamableServerSession(sessionId, initializeRequest.capabilities(),
						initializeRequest.clientInfo(), requestTimeout, requestHandlers, notificationHandlers,
						() -> this.onClose.apply(sessionId), this.jsonSchemaValidator),
				this.initRequestHandler.handle(initializeRequest));
	}

}
