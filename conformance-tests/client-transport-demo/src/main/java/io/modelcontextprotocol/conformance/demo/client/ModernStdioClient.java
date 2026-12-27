/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.client;

import java.util.Map;

import io.modelcontextprotocol.modern.McpSchema.Implementation;
import io.modelcontextprotocol.modern.McpSchema.TextContent;
import io.modelcontextprotocol.modern.McpSchema.Tool;
import io.modelcontextprotocol.modern.client.McpClient;
import io.modelcontextprotocol.modern.client.transport.StdioMcpClientTransport;

public class ModernStdioClient {

	private static final String SERVER_CLASS = "io.modelcontextprotocol.conformance.demo.server.ModernStdioServer";

	public static void main(String[] args) {
		var parameters = DemoInputs.serverParameters(args, SERVER_CLASS);

		// Modern 在 start() 时启动子进程，由创建传输的应用负责关闭。
		try (var transport = StdioMcpClientTransport.builder(parameters).stderrConsumer(System.err::println).start()) {
			var client = McpClient.sync(transport)
				.clientInfo(Implementation.builder("order-modern-client", "1.0.0").build())
				.build();

			// Modern 无需 initialize 握手。这里主动查询服务端支持的版本。
			var discovered = client.discover();
			System.out.println("discover=" + discovered.supportedVersions());

			var tools = client.listTools().list().tools();
			System.out.println("tools=" + tools.stream().map(Tool::name).toList());
			Tool tool = tools.stream()
				.filter(item -> DemoInputs.TOOL_NAME.equals(item.name()))
				.findFirst()
				.orElseThrow(() -> new IllegalStateException("Server did not list " + DemoInputs.TOOL_NAME));

			for (String orderId : DemoInputs.ORDER_IDS) {
				var result = client.tool(tool).arguments(Map.of("orderId", orderId)).call();
				var content = (TextContent) result.content().get(0);
				DemoInputs.printResult(orderId, result.isError(), content.text());
			}
		}
		System.out.println("Transport closed");
	}

}
