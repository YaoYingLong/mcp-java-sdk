/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.server.transport;

import java.io.IOException;

import jakarta.servlet.http.HttpServletResponse;

/**
 * Utility methods for working with {@link HttpServletResponse}. For internal use only.
 *
 * @author Daniel Garnier-Moiroux
 */
final class HttpServletResponseUtils {

	private static final String TEXT_EVENT_STREAM = "text/event-stream";

	private HttpServletResponseUtils() {
	}

	/**
	 * Prepares the response for streaming Server-Sent Events: sets the content type and
	 * the headers that keep intermediaries from caching, transforming or buffering the
	 * stream.
	 * <p>
	 * The headers are flushed immediately so the client receives something even when the
	 * server delays sending data.
	 * @param response The HTTP servlet response
	 */
	static void prepareSseResponse(HttpServletResponse response) throws IOException {
		/**
		 * 添加ContentType:text/event-stream，添加请求头Cache-Control和X-Accel-Buffering
		 * 将当前HTTP响应设置为SSE事件流，并立即将HTTP响应头发送给客户端，使客户端在收到第一条业务消息之前，就能确认SSE连接已经建立。
		 */
		// 告诉客户端当前响应采用 SSE 格式
		response.setContentType(TEXT_EVENT_STREAM);
		// 限制缓存复用，禁止中间节点转换响应内容
		response.setHeader("Cache-Control", "no-cache, no-transform");
		// 要求Nginx禁用响应缓冲
		response.setHeader("X-Accel-Buffering", "no");
		// 立即将HTTP响应头发送给客户端
		response.flushBuffer();
	}

}
