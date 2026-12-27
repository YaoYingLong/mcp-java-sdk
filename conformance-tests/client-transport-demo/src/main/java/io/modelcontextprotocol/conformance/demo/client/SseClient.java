/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.client;

import io.modelcontextprotocol.client.transport.HttpClientSseClientTransport;

@SuppressWarnings("deprecation")
public class SseClient {

	public static void main(String[] args) {
		int port = Integer.getInteger("port", 8082);

		// GET /sse 返回的 endpoint 事件会告知客户端后续 POST 请求的地址和会话 ID。
		var transport = HttpClientSseClientTransport.builder("http://127.0.0.1:" + port).sseEndpoint("/sse").build();

		LegacyClient.run(transport);
	}

}
