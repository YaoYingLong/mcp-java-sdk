/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.client;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import io.modelcontextprotocol.client.transport.ServerParameters;

final class DemoInputs {

	static final String TOOL_NAME = "lookup_order";

	static final List<String> ORDER_IDS = List.of("A100", "A404", "");

	private DemoInputs() {
	}

	static ServerParameters serverParameters(String[] args, String serverClass) {
		if (args.length != 1 || !Files.isRegularFile(Path.of(args[0]))) {
			throw new IllegalArgumentException("Expected one argument pointing to the server demo JAR");
		}

		// 子进程使用当前 JVM 的 Java 可执行文件，类路径只包含服务端 JAR。
		String java = ProcessHandle.current().info().command().orElseThrow();
		String serverJar = Path.of(args[0]).toAbsolutePath().toString();
		return ServerParameters.builder(java).args("-Dfile.encoding=UTF-8", "-cp", serverJar, serverClass).build();
	}

	static void printResult(String id, Boolean error, String text) {
		System.out.printf("[%s] error=%s %s%n", id, error, text);
	}

}
