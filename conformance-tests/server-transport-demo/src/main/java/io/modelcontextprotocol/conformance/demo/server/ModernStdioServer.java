/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.server;

import java.util.List;

import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.modern.McpSchema.CallToolResult;
import io.modelcontextprotocol.modern.McpSchema.Implementation;
import io.modelcontextprotocol.modern.McpSchema.TextContent;
import io.modelcontextprotocol.modern.McpSchema.Tool;
import io.modelcontextprotocol.modern.server.McpRequestContext;
import io.modelcontextprotocol.modern.server.McpServer;
import io.modelcontextprotocol.modern.server.McpSyncResponse;
import io.modelcontextprotocol.modern.server.feature.McpSyncTool;
import io.modelcontextprotocol.modern.server.feature.McpSyncToolRepository;
import io.modelcontextprotocol.modern.server.feature.ToolsFeature;
import io.modelcontextprotocol.modern.server.feature.ToolsPage;
import io.modelcontextprotocol.modern.server.transport.StdioMcpTransport;

public class ModernStdioServer implements McpSyncToolRepository {

	private final McpSyncTool lookupOrder = McpSyncTool
		.of(Tool.builder(Orders.NAME, Orders.INPUT_SCHEMA).description("按订单号查询发货状态").build(), (context, request) -> {
			Orders.Result result = Orders.lookup(request.arguments());
			return McpSyncResponse.result(CallToolResult.builder()
				.addContent(TextContent.builder(result.text()).build())
				.isError(result.error())
				.build());
		});

	@Override
	public ToolsPage list(McpRequestContext context, String cursor) {
		return ToolsPage.of(List.of(this.lookupOrder.definition()));
	}

	@Override
	public McpSyncTool find(McpRequestContext context, String name) {
		return Orders.NAME.equals(name) ? this.lookupOrder : null;
	}

	public static void main(String[] args) {
		var server = McpServer.builder()
			.serverInfo(Implementation.builder("order-modern-server", "1.0.0").build())
			.feature(ToolsFeature.ofSync(new ModernStdioServer()))
			.build();

		var transport = new StdioMcpTransport(server, McpJsonDefaults.getMapper());
		System.err.println("Modern stdio server started, pid=" + ProcessHandle.current().pid());

		// Modern 使用守护线程，主线程等待 stdin 到达 EOF 或传输关闭。
		transport.start().block();
	}

}
