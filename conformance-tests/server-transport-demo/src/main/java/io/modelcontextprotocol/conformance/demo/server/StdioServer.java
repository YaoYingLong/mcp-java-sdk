/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.server;

import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;

public class StdioServer {

	public static void main(String[] args) {
		var provider = new StdioServerTransportProvider(McpJsonDefaults.getMapper());

		// build() 安装会话工厂时已启动后台读写线程，主线程无需再读 System.in。
		var server = LegacyServer.create(provider);
		Runtime.getRuntime().addShutdownHook(new Thread(server::closeGracefully));

		// stdout 留给 JSON-RPC 消息。
		System.err.println("Legacy stdio server started, pid=" + ProcessHandle.current().pid());
	}

}
