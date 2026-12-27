/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.client;

import java.util.Map;

import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.spec.McpClientTransport;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.Implementation;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.spec.McpSchema.Tool;

final class LegacyClient {

	private LegacyClient() {
	}

	static void run(McpClientTransport transport) {
		var client = McpClient.sync(transport)
			.clientInfo(Implementation.builder("order-legacy-client", "1.0.0").build())
			.build();

		boolean closed;
		try {
			// initialize() 建立连接、协商协议版本，并由 SDK 自动发送 initialized 通知。
			var initialized = client.initialize();
			System.out.println("initialize=" + initialized.protocolVersion());
			System.out.println("server=" + initialized.serverInfo().name());

			var tools = client.listTools().tools();
			System.out.println("tools=" + tools.stream().map(Tool::name).toList());
			Tool tool = tools.stream()
				.filter(item -> DemoInputs.TOOL_NAME.equals(item.name()))
				.findFirst()
				.orElseThrow(() -> new IllegalStateException("Server did not list " + DemoInputs.TOOL_NAME));

			for (String orderId : DemoInputs.ORDER_IDS) {
				var request = CallToolRequest.builder(tool.name()).arguments(Map.of("orderId", orderId)).build();
				var result = client.callTool(request);
				var content = (TextContent) result.content().get(0);
				DemoInputs.printResult(orderId, result.isError(), content.text());
			}
		}
		finally {
			closed = client.closeGracefully();
		}

		if (!closed) {
			throw new IllegalStateException("MCP client failed to close gracefully");
		}
		System.out.println("Client closed");
	}

}
