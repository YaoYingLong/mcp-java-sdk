/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.conformance.demo.server;

import java.util.List;
import java.util.Map;

final class Orders {

	static final String NAME = "lookup_order";

	static final Map<String, Object> INPUT_SCHEMA = Map.of("type", "object", "properties",
			Map.of("orderId", Map.of("type", "string", "minLength", 1)), "required", List.of("orderId"),
			"additionalProperties", false);

	private Orders() {
	}

	static Result lookup(Map<String, Object> arguments) {
		// 两套 SDK 都在调用工具前校验输入，空订单号不会进入这里。
		String orderId = (String) arguments.get("orderId");
		if ("A100".equals(orderId)) {
			return new Result("SHIPPED", false);
		}
		return new Result("ORDER_NOT_FOUND", true);
	}

	record Result(String text, boolean error) {
	}

}
