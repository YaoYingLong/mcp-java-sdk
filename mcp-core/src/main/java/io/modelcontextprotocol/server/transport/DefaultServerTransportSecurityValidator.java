/*
 * Copyright 2026-2026 the original author or authors.
 */

package io.modelcontextprotocol.server.transport;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.modelcontextprotocol.util.Assert;

/**
 * Default implementation of {@link ServerTransportSecurityValidator} that validates the
 * Origin and Host headers against lists of allowed values.
 *
 * <p>
 * Supports exact matches and wildcard port patterns (e.g., "http://example.com:*" for
 * origins, "example.com:*" for hosts).
 *
 * @author Daniel Garnier-Moiroux
 * @see ServerTransportSecurityValidator
 * @see ServerTransportSecurityException
 */
public final class DefaultServerTransportSecurityValidator
		implements ServerTransportSecurityValidator, ServerHttpHeaderValidator {

	private static final String ORIGIN_HEADER = "Origin";

	private static final String HOST_HEADER = "Host";

	private final List<String> allowedOrigins;

	private final List<String> allowedHosts;

	/**
	 * Creates a new validator with the specified allowed origins and hosts.
	 * @param allowedOrigins List of allowed origin patterns. Supports exact matches
	 * (e.g., "http://example.com:8080") and wildcard ports (e.g., "http://example.com:*")
	 * @param allowedHosts List of allowed host patterns. Supports exact matches (e.g.,
	 * "example.com:8080") and wildcard ports (e.g., "example.com:*")
	 */
	private DefaultServerTransportSecurityValidator(List<String> allowedOrigins, List<String> allowedHosts) {
		Assert.notNull(allowedOrigins, "allowedOrigins must not be null");
		Assert.notNull(allowedHosts, "allowedHosts must not be null");
		this.allowedOrigins = allowedOrigins;
		this.allowedHosts = allowedHosts;
	}

	@Override
	@Deprecated
	public void validateHeaders(Map<String, List<String>> headers) throws ServerTransportSecurityException {
		// 传入的是http请求的所有请求头的key-val数据
		validate(new MapHeaderAccessor(headers));
	}

	@Override
	public void validate(HeaderAccessor headerAccessor) throws ServerTransportSecurityException {
		// 获取请求头中的Origin
		List<String> originValues = headerAccessor.getHeader(ORIGIN_HEADER);
		// 明显请求头中的Origin如果为空，默认跳过验证
		if (originValues != null && !originValues.isEmpty()) {
			// 这里其实就是校验请求头中的Origin是否包含在配置的allowedOrigins列表中，支持端口通配符配置
			validateOrigin(originValues.get(0));
		}

		// 如果allowedHosts为空列表也默认通过校验
		if (!allowedHosts.isEmpty()) {
			// 获取请求头中的Host
			List<String> hostValues = headerAccessor.getHeader(HOST_HEADER);
			// 明显请求头中的Host如果为空，默认跳过验证
			if (hostValues == null || hostValues.isEmpty()) {
				throw new ServerTransportSecurityException(421, "Invalid Host header");
			}
			// 如果允许列表为空，通过校验，如果配置了allowedHosts，从请求头中获取的Host为空，校验失败抛出异常
			// 遍历允许列表做不包含端口的前缀校验，如果端口非法会校验不通过，如果没有匹配内容校验不通过
			validateHost(hostValues.get(0));
		}
	}

	/**
	 * Validates a single origin value against the allowed origins. Subclasses can
	 * override this method to customize origin validation logic.
	 * @param origin The origin header value, or null if not present
	 * @throws ServerTransportSecurityException if the origin is not allowed
	 */
	protected void validateOrigin(String origin) throws ServerTransportSecurityException {
		// Origin absent = no validation needed (same-origin request)
		if (origin == null || origin.isBlank()) {
			// 如果传入的请求头中的Origin为空默认跳过验证
			return;
		}

		// 如果传入的请求头中的Origin不为空
		for (String allowed : allowedOrigins) {
			if (allowed.equals(origin)) {
				// 如果传入的请求头中的Origin不为空，匹配上允许列表中的某个值，通过校验
				return;
			} else if (allowed.endsWith(":*")) {
				// Wildcard port pattern: "http://example.com:*"
				// 如果配置的允许列表中的末尾是:*即放行多有端口，就仅仅截取非端口的部分
				String baseOrigin = allowed.substring(0, allowed.length() - 2);
				// 如果传入的请求头中的Origin值不带端口与配置的非端口部分相等通过校验
				// 如果带端口就做前缀匹配，端口合法就通过校验
				if (origin.equals(baseOrigin) || matchesWithPort(origin, baseOrigin)) {
					return;
				}
			}

		}
		// 如果传入的请求头中的Origin不为空，允许列表allowedOrigins为空，或者没有匹配上允许列表中配置的值抛出异常
		throw new ServerTransportSecurityException(403, "Invalid Origin header");
	}

	/**
	 * Validates a single host value against the allowed hosts.
	 * @param host The host header value, or null if not present
	 * @throws ServerTransportSecurityException if the host is not allowed
	 */
	private void validateHost(String host) throws ServerTransportSecurityException {
		if (allowedHosts.isEmpty()) {
			// 如果允许列表为空，通过校验
			return;
		}

		// 如果配置了allowedHosts，从请求头中获取的Host为空，校验失败抛出异常
		if (host == null || host.isBlank()) {
			throw new ServerTransportSecurityException(421, "Invalid Host header");
		}

		// 遍历允许列表匹配
		for (String allowed : allowedHosts) {
			if (allowed.equals(host)) {
				// 如果实际的host值是允许列表列的直接通过校验
				return;
			} else if (allowed.endsWith(":*")) {
				// Wildcard port pattern: "example.com:*"
				// 其实就是不包含端口的前缀校验，如果端口非法会校验不通过
				String baseHost = allowed.substring(0, allowed.length() - 2);
				if (host.equals(baseHost) || matchesWithPort(host, baseHost)) {
					return;
				}
			}
		}

		throw new ServerTransportSecurityException(421, "Invalid Host header");
	}

	/**
	 * Checks that {@code actual} is {@code allowed} followed by {@code ":"} and a valid
	 * port: 1 to 5 ASCII digits, in the range 1-65535.
	 */
	private static boolean matchesWithPort(String actual, String allowed) {
		if (!actual.startsWith(allowed + ":")) {
			// 如果 如果传入的请求头中的Origin或Host的值，不是配置的允许列表的不带端口的前缀说明不包含在配置列表中，直接返回false
			return false;
		}
		// 如果非端口部分相等，就将实际传入的值中的端口部分截取出来
		String port = actual.substring(allowed.length() + 1);
		if (port.isEmpty() || port.length() > 5) {
			// 如果截取的端口为空或长度大于5说明端口非法，返回false
			return false;
		}
		// 校验端口是否非法，每一个都必须是0-9之间的数字，如果是不是返回false
		for (int i = 0; i < port.length(); i++) {
			char c = port.charAt(i);
			if (c < '0' || c > '9') {
				return false;
			}
		}
		// 将端口转换成数字
		int portNumber = Integer.parseInt(port);
		// 如果数字不在1-65535之间就返回false，否则返回true
		return portNumber >= 1 && portNumber <= 65535;
	}

	/**
	 * Creates a new builder for constructing a DefaultServerTransportSecurityValidator.
	 * @return A new builder instance
	 */
	public static Builder builder() {
		return new Builder();
	}

	/**
	 * {@link HeaderAccessor} view over a {@code Map<String, List<String>>}, used to
	 * bridge the deprecated {@link #validateHeaders(Map)} to
	 * {@link #validate(HeaderAccessor)}.
	 */
	private static final class MapHeaderAccessor implements HeaderAccessor {

		private final Map<String, List<String>> headers;

		private MapHeaderAccessor(Map<String, List<String>> headers) {
			this.headers = headers;
		}

		@Override
		public List<String> getHeader(String name) {
			return headers.entrySet()
				.stream()
				.filter(entry -> entry.getKey().equalsIgnoreCase(name))
				.map(Map.Entry::getValue)
				.filter(Objects::nonNull)
				.findFirst()
				.orElse(List.of());
		}

		@Override
		public List<String> getHeaderNames() {
			return List.copyOf(headers.keySet());
		}

	}

	/**
	 * Builder for creating instances of {@link DefaultServerTransportSecurityValidator}.
	 */
	public static class Builder {

		private final List<String> allowedOrigins = new ArrayList<>();

		private final List<String> allowedHosts = new ArrayList<>();

		/**
		 * Adds an allowed origin pattern.
		 * @param origin The origin to allow (e.g., "http://localhost:8080" or
		 * "http://example.com:*")
		 * @return this builder instance
		 */
		public Builder allowedOrigin(String origin) {
			this.allowedOrigins.add(origin);
			return this;
		}

		/**
		 * Adds multiple allowed origin patterns.
		 * @param origins The origins to allow
		 * @return this builder instance
		 */
		public Builder allowedOrigins(List<String> origins) {
			Assert.notNull(origins, "origins must not be null");
			this.allowedOrigins.addAll(origins);
			return this;
		}

		/**
		 * Adds an allowed host pattern.
		 * @param host The host to allow (e.g., "localhost:8080" or "example.com:*")
		 * @return this builder instance
		 */
		public Builder allowedHost(String host) {
			this.allowedHosts.add(host);
			return this;
		}

		/**
		 * Adds multiple allowed host patterns.
		 * @param hosts The hosts to allow
		 * @return this builder instance
		 */
		public Builder allowedHosts(List<String> hosts) {
			Assert.notNull(hosts, "hosts must not be null");
			this.allowedHosts.addAll(hosts);
			return this;
		}

		/**
		 * Builds the validator instance.
		 * @return A new DefaultServerTransportSecurityValidator
		 */
		public DefaultServerTransportSecurityValidator build() {
			return new DefaultServerTransportSecurityValidator(allowedOrigins, allowedHosts);
		}

	}

}
