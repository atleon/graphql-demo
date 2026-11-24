package io.atleon.demo.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

final class GraphQLWebSocket implements AutoCloseable, WebSocket.Listener {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final HttpClient httpClient;

    private final WebSocketHandler webSocketHandler;

    public GraphQLWebSocket(String uri) throws Exception {
        this.httpClient = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
        this.webSocketHandler = initializeWebSocketHandler(httpClient, uri);
    }

    public void subscribe(String id, String query, Map<String, Object> input) throws Exception {
        Map<String, Object> payload = Map.of("query", query, "variables", Map.of("input", input));
        webSocketHandler.send(Map.of("type", "subscribe", "id", id, "payload", payload));
    }

    public JsonNode receiveNextMessageAsJsonNode() throws Exception {
        return webSocketHandler.receiveNextMessageAsJsonNode();
    }

    public void complete(String id) throws Exception {
        webSocketHandler.send(Map.of("type", "complete", "id", id));
    }

    @Override
    public void close() {
        try {
            webSocketHandler.close("close");
        } finally {
            httpClient.close();
        }
    }

    private static WebSocketHandler initializeWebSocketHandler(HttpClient httpClient, String uri) throws Exception {
        WebSocketHandler webSocketHandler = new WebSocketHandler(() -> newWebSocketBuilder(httpClient), uri);
        try {
            webSocketHandler.send(Map.of("type", "connection_init"));
            JsonNode initResponse = webSocketHandler.receiveNextMessageAsJsonNode();
            if (!"connection_ack".equals(initResponse.path("type").asText())) {
                throw new IllegalStateException("Missing connection_ack");
            }
            return webSocketHandler;
        } catch (Exception e) {
            webSocketHandler.close("Failed to initialize: " + e.getMessage());
            throw e;
        }
    }

    private static WebSocket.Builder newWebSocketBuilder(HttpClient httpClient) {
        return httpClient.newWebSocketBuilder().subprotocols("graphql-transport-ws");
    }

    private static final class WebSocketHandler implements WebSocket.Listener {

        private final WebSocket webSocket;

        private final StringBuilder fragments = new StringBuilder();

        private final BlockingQueue<JsonNode> messages = new LinkedBlockingQueue<>();

        public WebSocketHandler(Supplier<WebSocket.Builder> socketBuilderSupplier, String uri) throws Exception {
            this.webSocket = socketBuilderSupplier
                    .get()
                    .buildAsync(URI.create(uri), this)
                    .get(TIMEOUT.multipliedBy(2).toNanos(), TimeUnit.NANOSECONDS);
        }

        public void send(Map<String, Object> message) throws Exception {
            String data = OBJECT_MAPPER.writeValueAsString(message);
            webSocket.sendText(data, true).get(TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
        }

        public JsonNode receiveNextMessageAsJsonNode() throws Exception {
            JsonNode result = messages.poll(TIMEOUT.multipliedBy(4).toNanos(), TimeUnit.NANOSECONDS);
            if (result == null) {
                throw new NoSuchElementException("Failed to get next message");
            }
            return result;
        }

        public void close(String reason) {
            try {
                webSocket.sendClose(WebSocket.NORMAL_CLOSURE, reason).get(TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
            } catch (Exception error) {
                webSocket.abort();
            }
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            fragments.append(data);
            if (last) {
                try {
                    messages.add(OBJECT_MAPPER.readTree(fragments.toString()));
                } catch (Exception error) {
                    messages.add(createErrorMessage(error));
                }
                fragments.setLength(0);
            }
            webSocket.request(1);
            return CompletableFuture.completedStage(null);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            messages.add(createErrorMessage(error));
        }

        private static ObjectNode createErrorMessage(Throwable error) {
            return OBJECT_MAPPER.createObjectNode().put("type", "client_error").put("message", error.toString());
        }
    }
}
