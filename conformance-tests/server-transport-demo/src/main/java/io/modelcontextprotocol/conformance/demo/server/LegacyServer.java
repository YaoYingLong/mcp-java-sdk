/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.server;

import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import io.modelcontextprotocol.spec.McpServerTransportProvider;

final class LegacyServer {

	private LegacyServer() {
	}

	static McpSyncServer create(McpServerTransportProvider provider) {
		Tool tool = Tool.builder(Orders.NAME, Orders.INPUT_SCHEMA).description("按订单号查询发货状态").build();

		return McpServer.sync(provider)
			.serverInfo("order-legacy-server", "1.0.0")
			// 这里只做内存查询，直接执行可避免把 Servlet 的类加载器带入共享工作线程。
			// 换成阻塞式数据库或网络调用时应保留 SDK 默认的线程切换。
			.immediateExecution(true)
			.toolCall(tool, (exchange, request) -> {
				Orders.Result result = Orders.lookup(request.arguments());
				return CallToolResult.builder().addTextContent(result.text()).isError(result.error()).build();
			})
			.build();
	}

}
