/*
 * Copyright 2024 - 2026 the original author or authors.
 */

package io.modelcontextprotocol.client.transport;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Flow;
import java.util.concurrent.Flow.Publisher;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.modelcontextprotocol.spec.McpTransportException;
import io.modelcontextprotocol.util.Utils;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Utility class providing various operations for handling different types of HTTP
 * response bodies in the context of Model Context Protocol (MCP) clients.
 *
 * <p>
 * Defines Flux operators for processing Server-Sent Events (SSE), aggregate responses,
 * and bodiless responses. For internal use only: the public members are shared by the
 * SDK's HTTP client transports.
 *
 * @author Christian Tzolov
 * @author Dariusz Jędrzejczyk
 * @author Daniel Garnier-Moiroux
 */
// HTTP 传输共用的边界层：将 JDK Flow 的字节块适配成 Reactor 流，并完成 UTF-8、
// 行和 SSE 帧的增量解析。网络分块边界不保证落在字符、换行或 JSON 消息边界上。
// 收到 HttpResponse 还不等于释放连接：每条分支必须消费 body 或显式订阅后取消。
public final class ResponseBodyHandlers {

    /**
     * Bytes of SSE field framing a single line may carry on top of the message payload:
     * {@code "event: "} is the longest field prefix this parser recognises. Line
     * terminators are not counted, as they reset the running line length. Without this
     * allowance, an event carrying exactly the maximum message size would be rejected
     * because of the bytes the SSE wire format adds around it.
     */
    private static final int SSE_FRAMING_OVERHEAD = "event: ".length();

    /**
     * The type of an SSE event that does not name one with an {@code event:} field.
     */
    private static final String DEFAULT_EVENT_TYPE = "message";

    record SseEvent(String id, String event, String data) {
    }

    private ResponseBodyHandlers() {
    }

    /**
     * Adds {@link #SSE_FRAMING_OVERHEAD} to {@code maxSize}, saturating at
     * {@link Integer#MAX_VALUE} rather than overflowing into a negative bound that would
     * reject everything.
     */
    private static int plusFramingOverhead(int maxSize) {
        return maxSize > Integer.MAX_VALUE - SSE_FRAMING_OVERHEAD ? Integer.MAX_VALUE : maxSize + SSE_FRAMING_OVERHEAD;
    }

    /**
     * Converts a publisher of byte-buffer chunks into a flux of decoded string lines,
     * bounding how much memory a single line may occupy.
     *
     * <p>
     * The decoder buffers characters until it encounters a line terminator, so a peer
     * that never terminates a line (or sends an enormous one) would force the transport
     * to buffer it in memory. Exceeding the bound fails the flux, which cancels the
     * subscription and so closes the connection.
     *
     * <p>
     * The bound is allowed {@link #SSE_FRAMING_OVERHEAD} extra characters so that the SSE
     * framing around a payload does not count against the payload's own budget: only SSE
     * streams are read line by line, so every caller of this method is parsing one.
     *
     * <p>
     * This only bounds a single line. What accumulates across lines is bounded where it
     * accumulates: see {@link #decodeSseResponse} for multi-line SSE events and
     * {@link #decodeAggregateResponse} for whole response bodies.
     *
     * @param publisher the response body
     * @param maxSize   the maximum number of bytes read for a single inbound message
     */
    public static Flux<String> decodeLines(Publisher<List<ByteBuffer>> publisher, int maxSize) {
        // 每次订阅新建有状态解码器，保存跨 ByteBuffer 的 UTF-8 残片及未完成行。
        // 行长、SSE 事件累积和普通响应体总字节分别在各自层检查，不限制 SSE 流总寿命。
        return Flux.defer(() -> {
            Utf8LineDecoder dec = new Utf8LineDecoder(plusFramingOverhead(maxSize));
            // 将JDK的Publisher转换成Reactor的Flux，后续通过订阅这个Publisher，持续接收响应体数据。
            return JdkFlowAdapter.flowPublisherToFlux(publisher)
                    .concatMapIterable(dec::decode)
                    .concatWith(Flux.defer(() -> Flux.fromIterable(dec.flush())));
        });
    }

    /**
     * Parses a flux of SSE-formatted lines into a flux of {@link SseEvent}, bounding how
     * much memory a single event may occupy.
     *
     * @param lines   the SSE-formatted lines to parse
     * @param maxSize the maximum number of bytes that may accumulate for a single SSE
     *                event
     */
    static Flux<SseEvent> decodeSseResponse(Flux<String> lines, int maxSize) {
        // 一条 SSE 事件可能有多行 data；空行提交事件，流结束还需 flush 最后一个事件。
        // 此处只解析封装，不判断 data 是 initialize 结果、工具响应还是通知。
        return Flux.defer(() -> {
            SseEventParser parser = new SseEventParser(maxSize);
            return lines.<SseEvent>handle((line, sink) -> parser.feed(line).ifPresent(sink::next))
                    .concatWith(Mono.defer(() -> parser.flush().map(Mono::just).orElseGet(Mono::empty)));
        });
    }

    /**
     * Decodes an SSE response body into the data of its events of type {@code eventType},
     * skipping events whose data is empty. Lines and events are bounded as by
     * {@link #decodeLines} and {@link #decodeSseResponse}.
     *
     * @param publisher the response body
     * @param maxSize   the maximum number of bytes that may accumulate for a single SSE
     *                  event
     * @param eventType the type of the events to keep
     */
    public static Flux<String> decodeSseData(Publisher<List<ByteBuffer>> publisher, int maxSize, String eventType) {
        return decodeSseResponse(decodeLines(publisher, maxSize), maxSize)
                .filter(event -> eventType.equals(event.event()) && !event.data().isEmpty())
                .map(SseEvent::data);
    }

    /**
     * Collects all byte-buffer chunks from the publisher into a single UTF-8 decoded
     * string, bounding how much memory it may occupy. A peer sending a body larger than
     * {@code maxSize} has its response aborted instead of forcing the transport to buffer
     * it in memory.
     *
     * @param publisher the response body
     * @param maxSize   the maximum number of bytes read for the response body
     */
    public static Mono<String> decodeAggregateResponse(Publisher<List<ByteBuffer>> publisher, int maxSize) {
        return boundTotalBytes(publisher, maxSize).collectList().map(buffers -> {
            int totalSize = buffers.stream().mapToInt(ByteBuffer::remaining).sum();
            ByteBuffer combined = ByteBuffer.allocate(totalSize);
            buffers.forEach(combined::put);
            combined.flip();
            return StandardCharsets.UTF_8.decode(combined).toString();
        }).defaultIfEmpty("");
    }

    /**
     * Subscribes to the body publisher to release the underlying connection, discarding
     * all bytes, then propagates the given error.
     *
     * <p>
     * Nothing accumulates here, so the bound is not protecting memory: it stops a peer
     * from making the transport read an unbounded body only to throw it away. Should the
     * body outgrow {@code maxSize}, or fail to be read, that failure is dropped and
     * {@code error} is propagated all the same, as it is the reason the body is being
     * discarded in the first place.
     *
     * @param body    the response body
     * @param maxSize the maximum number of bytes read for the response body
     * @param error   the error to propagate once the body has been discarded
     */
    static <T> Flux<T> drainThenError(Publisher<List<ByteBuffer>> body, int maxSize, Throwable error) {
        return boundTotalBytes(body, maxSize).onErrorComplete().thenMany(Mono.error(error));
    }

    /**
     * Reads the body as text, then propagates a {@link McpTransportException} carrying
     * {@code message} followed by that text, so that what the server said about the
     * failure reaches the caller. The body is read under the same bound as any other.
     *
     * @param body    the response body
     * @param maxSize the maximum number of bytes read for the response body
     * @param message describes the failure the body explains
     */
    static <T> Flux<T> readThenError(Publisher<List<ByteBuffer>> body, int maxSize, String message) {
        return decodeAggregateResponse(body, maxSize).flatMapMany(text -> Flux
                .error(new McpTransportException(Utils.hasText(text) ? message + ", response body: " + text : message)));
    }

    /**
     * Subscribes to the body publisher to release the underlying connection, discarding
     * all bytes, then completes empty.
     *
     * <p>
     * As in {@link #drainThenError}, the bound caps what a peer can make the transport
     * read rather than what it can make it hold.
     *
     * @param body    the response body
     * @param maxSize the maximum number of bytes read for the response body
     */
    static <T> Flux<T> drain(Publisher<List<ByteBuffer>> body, int maxSize) {
        return boundTotalBytes(body, maxSize).thenMany(Flux.empty());
    }

    /**
     * Subscribes to the body publisher only to cancel it, which releases the underlying
     * connection without reading the body, then completes empty.
     *
     * <p>
     * Unlike {@link #drain}, this suits a body that may never end, such as an SSE stream
     * whose content is of no further interest.
     *
     * @param body the response body
     */
    public static <T> Flux<T> cancel(Publisher<List<ByteBuffer>> body) {
        return Flux.defer(() -> {
            cancelBody(body);
            return Flux.empty();
        });
    }

    /**
     * Sends the request with the body exposed as a publisher. Cancelling the returned
     * {@code Mono} aborts the exchange, and a response that is discarded has its body
     * cancelled, which releases the connection.
     *
     * @param httpClient the client to send with
     * @param request    the request
     */
    public static Mono<HttpResponse<Publisher<List<ByteBuffer>>>> sendAsync(HttpClient httpClient,
                                                                            HttpRequest request) {
        // 手动桥接CompletableFuture：取消订阅会取消HTTP交换；若响应与取消竞争，
        // doOnDiscard仍需负责取消无人消费的body。取消产生的CancellationException
        // 在这里作为结束处理，避免把本方主动关闭当成额外网络错误继续传播。
        // Not Mono.fromFuture: cancelling aborts the exchange, and the HttpClient then
        // fails the future with a CompletionException wrapping a CancellationException,
        // which fromFuture reports as a dropped error. Only this method can cancel the
        // future, so that failure is ignored here. Replace with a plain fromFuture,
        // keeping
        // the doOnDiscard, once https://github.com/reactor/reactor-core/issues/4415 is
        // resolved.

        /**
         * 这里返回的内容
         * - ByteBuffer：一块二进制数据
         * - List<ByteBuffer>：一批二进制数据块
         * - Publisher<List<ByteBuffer>>：可以持续发布多批二进制数据的响应体
         * - HttpResponse<...>：包含状态码、响应头和响应体的HTTP响应对象
         * - Mono<HttpResponse<...>>：异步获取一次HTTP响应对象
         *
         * Publisher是jdk自己定义的接口，它和Reactor使用的org.reactivestreams.Publisher属于不同的接口体系，后面SDK会通过JdkFlowAdapter进行转换。
         *
         * 注意create中的代码并不是立即执行，里面的 Lambda 表达式需要等到订阅发生时才会执行
         */
        return Mono.<HttpResponse<Publisher<List<ByteBuffer>>>>create(sink -> {
                    /**
                     * 调用JDK HttpClient.sendAsync()，发送http请求到服务端
                     *
                     * 需要特别注意第二个参数HttpResponse.BodyHandlers.ofPublisher()，它决定了JDK收到HTTP响应后，如何处理响应体。
                     * JDK提供多种响应体处理方式：
                     * - ofString()：response.body()类型为String，响应对象在完整响应体读取并转换完成后可获取
                     * - ofByteArray()：response.body()类型为byte[]，响应对象在完整响应体读取完成后可获取
                     * - ofInputStream()：response.body()类型为InputStream，响应对象在响应头读取完成后即可获取
                     * - ofPublisher()：response.body()类型为Publisher<List<ByteBuffer>>，响应对象在响应头读取完成后即可获取
                     *
                     * SSE是一个可能长时间不结束的响应，如果服务端一直保持连接，ofString()就需要一直等待响应体结束，无法及时将每条SSE消息交给业务代码。
                     *
                     * exchange 是一个用来表示本次异步 HTTP 请求结果的 Future 对象，它刚被创建时，请求可能还在发送途中。
                     * 调用 httpClient.sendAsync() 后，当前线程不需要阻塞等待请求结果，可以继续往下执行，注册取消和完成回调。
                     */
                    CompletableFuture<HttpResponse<Publisher<List<ByteBuffer>>>> exchange = httpClient.sendAsync(request,
                            HttpResponse.BodyHandlers.ofPublisher());
                    // 注册Reactor订阅取消时的回调，在建立Reactor订阅和JDK HTTP请求之间的取消关联，当客户端主动取消时会执行exchange.cancel(true)
                    sink.onCancel(() -> exchange.cancel(true));
                    // 注册 CompletableFuture 完成时的回调, 即发送完成后执行
                    exchange.whenComplete((response, error) -> {
                        /**
                         * 这里的response类型其实就是HttpResponse<Publisher<List<ByteBuffer>>>当返回HttpResponse时，响应头已经读取完成，但响应体可能尚未全部到达。
                         * 服务端是先将响应头先发送响应给客户端，然后再发送响应体给客户端的
                         *
                         * 读取完响应头后，就可以构建HttpResponse对象并完成CompletableFuture，此时response.body()拿到的是一个可以持续获取响应体数据的Publisher对象，
                         * 即使服务端还没有发送任何响应体数据，这个对象也已经存在了，所以exchange.whenComplete()只会执行一次。后续响应体的数据由Publisher持续接收和传递
                         *
                         * 需要注意error==null不代表HTTP状态码是200
                         */
                        if (error == null) {
                            // Emit the response so the body can be consumed.
                            // If the surrounding Mono was cancelled though and due to a race
                            // the headers were already parsed, the below call will simply
                            // discard the response.
                            /**
                             * 发送完成后收到响应结果后，如果error为空，表示发送成功，执行sink.success传入响应结果
                             * 把这个response对象传给下游，Reactor传递onNext信号，确切说会产生两个信号onNext(response)，onComplete()
                             */
                            sink.success(response);
                            return;
                        }
                        /**
                         * CompletableFuture 在异步执行发生异常时，可能会在原始异常外面包装一层 CompletionException
                         * 本来发生的是CancellationException，但是在 whenComplete() 中拿到的异常可能是
                         * CompletionException
                         *     └── CancellationException
                         */
                        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause()
                                : error;
                        /**
                         * 之所以取消异常要调用sink.success()，是因为如果客户端主动关闭MCP连接，还先执行上面注册的订阅取消时的回调exchange.cancel(true)
                         * 导致JDK 终止 HTTP 请求CompletableFuture 异常完成，然后执行到当前的exchange.whenComplete()
                         * 这里的异常是客户端主动取消请求产生的，属于预期行为，如果此时继续执行sink.error(cause)，
                         * 由于 Reactor 下游可能已经取消订阅，已经没有订阅者接收这个异常，就有可能产生类似下面的日志。
                         *
                         * Operator called default onErrorDropped
                         *
                         * java.util.concurrent.CompletionException:
                         *     java.util.concurrent.CancellationException:
                         *         Request cancelled
                         *
                         *
                         * 需要注意的是sink.success(response)和sink.success()是有区别的，sink.success()在订阅有效时它只产生onComplete()不向下游传递任何数据
                         * 因此不会触发需要响应对象的逻辑：.flatMapMany(httpResponse -> ...)
                         */
                        if (cause instanceof CancellationException) {
                            sink.success();
                        } else {
                            sink.error(cause);
                        }
                    });
                })
                /**
                 * 之所以doOnDiscard还需要取消一次，前面明明已经有sink.onCancel(() -> exchange.cancel(true))为什么这里还要调用cancelBody(body)
                 * 是因为存在一个并发竞争问题，如收到响应和取消操作恰好同时发生，下游的flatMapMany可能不会正常执行，也就意味着没有人去订阅response.body()
                 * 这个 body 背后依然关联着 JDK HttpClient 的连接资源。如果一直没有人消费或取消这个 Publisher，连接相关资源就可能无法正常释放。
                 * 当上游 Mono.create() 因为取消而丢弃一个已经生成的 HttpResponse 时，Reactor 会调用这里的清理逻辑。
                 * 注意，doOnDiscard() 是针对 Reactor 支持的丢弃场景注册的清理回调。正常交给下游的响应，仍然需要由下游自己负责消费或取消响应体。
                 *
                 *
                 */
                .doOnDiscard(HttpResponse.class, response -> {
                    if (response.body() instanceof Publisher<?> body) {
                        cancelBody(body);
                    }
                });
    }

    private static void cancelBody(Publisher<?> body) {
        // 这里之所以需要先订阅是因为真正提供取消能力的是 Subscription，而要拿到 Subscription，就需要先订阅 Publisher。
        body.subscribe(CancellingSubscriber.INSTANCE);
    }

    /**
     * Flattens the body into its individual byte buffers, failing once more than
     * {@code maxSize} bytes have passed through. Failing cancels the subscription, which
     * closes the connection and so stops the peer from streaming any more.
     */
    private static Flux<ByteBuffer> boundTotalBytes(Publisher<List<ByteBuffer>> body, int maxSize) {
        return Flux.defer(() -> {
            // Held in an array because the handle callback below cannot mutate a
            // captured local. The enclosing defer gives each subscriber its own.
            long[] totalBytes = new long[1];
            return JdkFlowAdapter.flowPublisherToFlux(body)
                    .flatMapIterable(list -> list)
                    .<ByteBuffer>handle((buffer, sink) -> {
                        totalBytes[0] += buffer.remaining();
                        if (totalBytes[0] > maxSize) {
                            sink.error(new McpTransportException(
                                    "Inbound response body exceeds the maximum allowed size of " + maxSize + " bytes"));
                            return;
                        }
                        sink.next(buffer);
                    });
        });
    }

    /**
     * Stateful UTF-8 decoder that splits a stream of byte-buffer chunks into complete
     * lines. Handles multi-byte characters split across chunk boundaries, and terminates
     * a line on {@code "\r\n"}, {@code "\r"} or {@code "\n"} alike, as the SSE wire
     * format does. Bytes that do not decode are replaced rather than reported, so a peer
     * sending one does not cost the stream.
     */
    static final class Utf8LineDecoder {

        /**
         * Undecodable input costs one replacement character rather than the stream: a
         * decoder left on the default {@link CodingErrorAction#REPORT} fails the whole
         * response over a single byte a peer mangled, and takes with it the lines already
         * decoded from the same chunk, because {@link #decode(List)} throws instead of
         * returning them. A body cut short mid-character is enough to hit it. This
         * matches {@link java.net.http.HttpResponse.BodySubscribers#fromLineSubscriber},
         * the path this decoder replaces, which configured the same two actions.
         */
        private final CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPLACE)
                .onUnmappableCharacter(CodingErrorAction.REPLACE);

        private final CharBuffer charBuffer = CharBuffer.allocate(4096);

        private final StringBuilder leftover = new StringBuilder();

        /**
         * The maximum number of bytes a single line may occupy. Measured against
         * {@link #leftover}'s length in characters, which for UTF-8 is never more than
         * the number of bytes those characters were decoded from, so a line is only ever
         * rejected once it has genuinely exceeded the bound in bytes.
         */
        private final int maxSize;

        /**
         * How many leading characters of {@link #leftover} are already known to hold no
         * line terminator, so that the search for one resumes where the previous search
         * ended instead of restarting at the beginning of the buffer. Without it, a long
         * line is searched again in full for every chunk that arrives, which makes
         * reading an event cost time proportional to the square of its length.
         *
         * @see <a href=
         * "https://github.com/modelcontextprotocol/java-sdk/issues/1042">#1042</a>
         */
        private int scannedForLineTerminator = 0;

        /**
         * Whether the line just emitted was terminated by a CR, so that a LF opening what
         * follows completes that terminator instead of ending a line of its own. A CR is
         * emitted on as soon as it arrives, before it is known whether a LF follows it,
         * and the two may be split across chunks.
         */
        private boolean crTerminatedPreviousLine = false;

        // Holds partial UTF-8 sequences left over from a previous chunk (max 3 bytes
        // for a BMP code point; 4 bytes for a supplementary one).
        private ByteBuffer pendingBytes = ByteBuffer.allocate(0);

        Utf8LineDecoder(int maxSize) {
            this.maxSize = maxSize;
        }

        List<String> decode(List<ByteBuffer> chunk) {
            List<String> lines = new ArrayList<>();
            for (ByteBuffer bb : chunk) {
                ByteBuffer input = bb;
                if (pendingBytes.hasRemaining()) {
                    ByteBuffer merged = ByteBuffer.allocate(pendingBytes.remaining() + bb.remaining());
                    merged.put(pendingBytes).put(bb);
                    merged.flip();
                    pendingBytes = ByteBuffer.allocate(0);
                    input = merged;
                }
                while (true) {
                    CoderResult result = decoder.decode(input, charBuffer, false);
                    drainCharBuffer();
                    extractCompletedLines(lines);
                    // Unreachable while the decoder replaces undecodable input, but kept
                    // so that an error result cannot spin this loop: it is neither an
                    // underflow nor an overflow.
                    if (result.isError()) {
                        try {
                            result.throwException();
                        } catch (CharacterCodingException e) {
                            throw new RuntimeException(e);
                        }
                    }
                    if (result.isUnderflow()) {
                        if (input.hasRemaining()) {
                            pendingBytes = ByteBuffer.allocate(input.remaining());
                            pendingBytes.put(input).flip();
                        }
                        break;
                    }
                }
            }
            return lines;
        }

        List<String> flush() {
            ByteBuffer tail = pendingBytes.hasRemaining() ? pendingBytes : ByteBuffer.allocate(0);
            CoderResult result = decoder.decode(tail, charBuffer, true);
            while (result.isOverflow()) {
                drainCharBuffer();
                result = decoder.decode(tail, charBuffer, true);
            }
            drainCharBuffer();
            if (result.isError()) {
                try {
                    result.throwException();
                } catch (CharacterCodingException e) {
                    throw new RuntimeException(e);
                }
            }

            result = decoder.flush(charBuffer);
            while (result.isOverflow()) {
                drainCharBuffer();
                result = decoder.flush(charBuffer);
            }
            drainCharBuffer();
            pendingBytes = ByteBuffer.allocate(0);

            List<String> lines = new ArrayList<>();
            extractCompletedLines(lines);
            if (leftover.length() > 0) {
                String last = leftover.toString();
                leftover.setLength(0);
                this.scannedForLineTerminator = 0;
                lines.add(last);
            }
            this.crTerminatedPreviousLine = false;
            return lines;
        }

        private void drainCharBuffer() {
            charBuffer.flip();
            leftover.append(charBuffer);
            charBuffer.clear();
        }

        private void extractCompletedLines(List<String> out) {
            while (true) {
                if (this.crTerminatedPreviousLine) {
                    if (leftover.length() == 0) {
                        // The LF, if there is one, is in a chunk that has not arrived.
                        return;
                    }
                    if (leftover.charAt(0) == '\n') {
                        leftover.delete(0, 1);
                    }
                    this.crTerminatedPreviousLine = false;
                }
                int terminatorIdx = indexOfLineTerminator(this.scannedForLineTerminator);
                if (terminatorIdx == -1) {
                    this.scannedForLineTerminator = leftover.length();
                    if (leftover.length() > this.maxSize) {
                        throw new McpTransportException(
                                "Inbound line exceeds the maximum allowed size of " + this.maxSize + " bytes");
                    }
                    return;
                }
                out.add(leftover.substring(0, terminatorIdx));
                this.crTerminatedPreviousLine = leftover.charAt(terminatorIdx) == '\r';
                leftover.delete(0, terminatorIdx + 1);
                // What is left starts after the terminator, so none of it has been
                // searched yet.
                this.scannedForLineTerminator = 0;
            }
        }

        /**
         * Index of the first CR or LF in {@link #leftover} at or after {@code from}, or
         * {@code -1} when there is none.
         */
        private int indexOfLineTerminator(int from) {
            for (int i = from; i < leftover.length(); i++) {
                char c = leftover.charAt(i);
                if (c == '\n' || c == '\r') {
                    return i;
                }
            }
            return -1;
        }

    }

    /**
     * Stateful SSE line parser. Accumulates {@code data:}, {@code id:} and {@code event:}
     * fields until a blank line dispatches the event. Per the SSE spec, {@code id} is the
     * last event ID and persists across events until re-set, with an empty value clearing
     * it; {@code event} and {@code data} are reset by every blank line, so an event that
     * does not name its type is a {@code message} event whatever preceded it. A blank
     * line dispatches only when a {@code data:} field was seen, whether or not it carried
     * a value. Comments and fields the parser does not handle, such as {@code retry:},
     * are ignored as the spec requires.
     *
     * @see <a href=
     * "https://html.spec.whatwg.org/multipage/server-sent-events.html#event-stream-interpretation">Interpreting
     * an event stream</a>
     */
    static final class SseEventParser {

        private static final Logger logger = LoggerFactory.getLogger(SseEventParser.class);

        private final StringBuilder data = new StringBuilder();

        /**
         * The maximum number of bytes that may accumulate for a single SSE event. A peer
         * that never terminates an event (e.g. an endless stream of {@code data:} lines)
         * has its stream aborted instead of exhausting memory. The accumulated data is
         * measured in characters, which for UTF-8 is never more than the number of bytes
         * it was decoded from.
         */
        private final int maxSize;

        private String id;

        private String event;

        SseEventParser(int maxSize) {
            this.maxSize = maxSize;
        }

        /**
         * 服务端发送如下SSE消息:
         * id: 102
         * event: message
         * data: {"jsonrpc":"2.0","method":"notifications/tools/list_changed"}
         */
        Optional<SseEvent> feed(String line) {
            if (line.isEmpty()) {
                return flush();
            }
            if (line.startsWith("data:")) {
                // Every data field appends its value followed by a separator, so a
                // valueless `data:` line still marks the event as carrying data and gets
                // dispatched with empty data. Servers send such an event to prime a
                // stream, and dropping it leaves the request it answers hanging.
                String value = line.substring(5).trim();
                // Measured before appending, so that an event carrying exactly
                // maxSize of data is accepted: the trailing separator below is
                // stripped again before the event is emitted.
                if (data.length() + value.length() > this.maxSize) {
                    // 如果长度超过限制抛出异常
                    throw new McpTransportException(
                            "Inbound SSE event exceeds the maximum allowed size of " + this.maxSize + " bytes");
                }
                // 解析出的截掉data:的内容append到data中
                data.append(value).append('\n');
            } else if (line.startsWith("id:")) {
                String value = line.substring(3).trim();
                // The spec ignores an id carrying a NULL, and an empty id resets the last
                // event ID, which leaves nothing to resume from.
                if (value.indexOf('\0') == -1) {
                    id = value.isEmpty() ? null : value;
                }
            } else if (line.startsWith("event:")) {
                String value = line.substring(6).trim();
                event = value.isEmpty() ? null : value;
            } else if (line.startsWith(":")) {
                logger.debug("Ignoring comment line: {}", line);
            } else {
                // The SSE spec mandates that fields the client does not know about, such
                // as `retry:`, are ignored rather than treated as a protocol error.
                logger.debug("Ignoring unknown SSE field line: {}", line);
            }
            return Optional.empty();
        }

        /**
         * Emits the pending event, if a {@code data:} field was seen, and resets the
         * per-event state. The event type is reset even when nothing is dispatched, as
         * the spec requires, while the id is the last event ID and so survives. An event
         * that did not name its type is emitted as a {@code message} event.
         */
        Optional<SseEvent> flush() {
            String type = this.event;
            this.event = null;
            if (data.isEmpty()) {
                return Optional.empty();
            }
            SseEvent result = new SseEvent(id, type != null ? type : DEFAULT_EVENT_TYPE, data.toString().trim());
            data.setLength(0);
            return Optional.of(result);
        }

    }

    private static class CancellingSubscriber implements Flow.Subscriber<Object> {

        private static final CancellingSubscriber INSTANCE = new CancellingSubscriber();

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            // 拿到订阅关系以后，立即取消，不主动请求任何数据
            subscription.cancel();
        }

        @Override
        public void onNext(Object item) {
        }

        @Override
        public void onError(Throwable throwable) {
        }

        @Override
        public void onComplete() {
        }

    }

}
