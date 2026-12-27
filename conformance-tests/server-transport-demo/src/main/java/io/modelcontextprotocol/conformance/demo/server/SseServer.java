/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.server;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import io.modelcontextprotocol.server.transport.DefaultServerTransportSecurityValidator;
import io.modelcontextprotocol.server.transport.HttpServletSseServerTransportProvider;
import org.apache.catalina.startup.Tomcat;

@SuppressWarnings("deprecation")
public class SseServer {

	private static final String SSE_ENDPOINT = "/sse";

	private static final String MESSAGE_ENDPOINT = "/messages";

	public static void main(String[] args) throws Exception {
		int port = Integer.getInteger("port", 8082);
		String host = "127.0.0.1:" + port;

		var provider = HttpServletSseServerTransportProvider.builder()
			.sseEndpoint(SSE_ENDPOINT)
			.messageEndpoint(MESSAGE_ENDPOINT)
			.keepAliveInterval(Duration.ofSeconds(30))
			.httpHeaderValidator(DefaultServerTransportSecurityValidator.builder()
				.allowedHost(host)
				.allowedOrigin("http://" + host)
				.build())
			.build();

		var server = LegacyServer.create(provider);
		Tomcat tomcat = new Tomcat();

		try {
			String baseDir = Files.createDirectories(Path.of("target", "tomcat-sse-" + port))
				.toAbsolutePath()
				.toString();

			tomcat.setBaseDir(baseDir);
			tomcat.setPort(port);
			var connector = tomcat.getConnector();
			connector.setProperty("address", "127.0.0.1");

			// GET 建立会话，POST 按 sessionId 查找会话，两个路径共享同一个 Servlet。
			var context = tomcat.addContext("", baseDir);
			Tomcat.addServlet(context, "mcpSseServlet", provider).setAsyncSupported(true);
			context.addServletMappingDecoded(SSE_ENDPOINT, "mcpSseServlet");
			context.addServletMappingDecoded(MESSAGE_ENDPOINT, "mcpSseServlet");

			tomcat.start();
			if (connector.getLocalPort() < 0) {
				throw new IllegalStateException("Failed to bind SSE server on port " + port);
			}

			System.out.println("SSE endpoint: http://" + host + SSE_ENDPOINT);
			System.out.println("Press Enter to stop the server.");
			System.in.read();
		}
		finally {
			try {
				server.closeGracefully();
			}
			finally {
				try {
					tomcat.stop();
				}
				finally {
					tomcat.destroy();
				}
			}
		}
	}

}
