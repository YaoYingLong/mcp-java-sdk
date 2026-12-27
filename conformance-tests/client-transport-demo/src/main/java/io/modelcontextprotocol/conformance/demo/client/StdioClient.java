/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.client;

import io.modelcontextprotocol.client.transport.StdioClientTransport;
import io.modelcontextprotocol.json.McpJsonDefaults;

public class StdioClient {

	private static final String SERVER_CLASS = "io.modelcontextprotocol.conformance.demo.server.StdioServer";

	public static void main(String[] args) {
		var parameters = DemoInputs.serverParameters(args, SERVER_CLASS);

		// Legacy 在 connect() 时才启动子进程，子进程的 stdout 专用于 JSON-RPC。
		var transport = new StdioClientTransport(parameters, McpJsonDefaults.getMapper());
		transport.setStdErrorHandler(System.err::println);

		LegacyClient.run(transport);
	}

}
