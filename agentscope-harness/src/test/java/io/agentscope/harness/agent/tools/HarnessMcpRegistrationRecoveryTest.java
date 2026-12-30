/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.agentscope.harness.agent.tools;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.journal.InMemoryThreadJournalStore;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.Model;
import io.agentscope.harness.agent.HarnessAgent;
import io.agentscope.harness.agent.filesystem.local.LocalFilesystem;
import io.agentscope.harness.agent.testing.HarnessQuiescence;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Flux;

@HarnessQuiescence
class HarnessMcpRegistrationRecoveryTest {
    @TempDir Path workspace;

    @Test
    void closeCanFinishWhileRecoveryListenerWaitsForShutdown() throws Exception {
        try (Server server = new Server()) {
            writeConfig(server, false, 2);
            var entered = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            HarnessAgent agent =
                    HarnessAgent.builder()
                            .name("shutdown")
                            .model(model())
                            .workspace(workspace)
                            .abstractFilesystem(new LocalFilesystem(workspace))
                            .threadJournalStore(new InMemoryThreadJournalStore())
                            .mcpServerRegistrationListener(
                                    result -> {
                                        if (result.status()
                                                == McpServerRegistrationResult.Status.SUCCESS) {
                                            entered.countDown();
                                            try {
                                                release.await(15, TimeUnit.SECONDS);
                                            } catch (InterruptedException e) {
                                                Thread.currentThread().interrupt();
                                            }
                                        }
                                    })
                            .build();
            server.available.set(true);
            boolean notified = entered.await(10, TimeUnit.SECONDS);
            var closing = java.util.concurrent.CompletableFuture.runAsync(agent::close);
            try {
                assertTrue(notified);
                closing.get(5, TimeUnit.SECONDS);
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__search"));
            } finally {
                release.countDown();
                closing.get(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void optionalServerRecoversOnSameHarnessAndSessionWithoutExposingDeniedTools()
            throws Exception {
        try (Server server = new Server()) {
            var results = new LinkedBlockingQueue<McpServerRegistrationResult>();
            Model model = model();
            writeConfig(server, false, 5);
            HarnessAgent agent = build(model, results);
            try (agent) {
                assertEquals(
                        McpServerRegistrationResult.Status.FAILED, awaitResult(results).status());
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__search"));
                assertTrue(agent.getToolkit().getToolNames().contains("read_file"));
                String sessionId = java.util.UUID.randomUUID().toString();
                var context = RuntimeContext.builder().userId("user").sessionId(sessionId).build();
                agent.call("first", context).block(Duration.ofSeconds(10));
                server.available.set(true);
                McpServerRegistrationResult result;
                do {
                    result = awaitResult(results);
                } while (result.status() == McpServerRegistrationResult.Status.FAILED);
                assertEquals(McpServerRegistrationResult.Status.SUCCESS, result.status());
                assertTrue(agent.getToolkit().getToolNames().contains("tickets__search"));
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__delete"));
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__internal"));
                ChatResponse toolCall =
                        new ChatResponse(
                                "tool",
                                List.of(
                                        ToolUseBlock.builder()
                                                .id("call-search")
                                                .name("tickets__search")
                                                .input(Map.of())
                                                .content("{}")
                                                .build()),
                                null,
                                Map.of(),
                                "tool_use");
                ChatResponse done = reply();
                AtomicInteger rounds = new AtomicInteger();
                when(model.stream(anyList(), any(), any()))
                        .thenAnswer(
                                invocation -> {
                                    List<io.agentscope.core.model.ToolSchema> tools =
                                            invocation.getArgument(1);
                                    assertTrue(
                                            tools.stream()
                                                    .anyMatch(
                                                            tool ->
                                                                    tool.getName()
                                                                            .equals(
                                                                                    "tickets__search")));
                                    assertFalse(
                                            tools.stream()
                                                    .anyMatch(
                                                            tool ->
                                                                    tool.getName()
                                                                            .equals(
                                                                                    "tickets__delete")));
                                    return Flux.just(
                                            rounds.getAndIncrement() == 0 ? toolCall : done);
                                });
                agent.call(
                                "second",
                                RuntimeContext.builder()
                                        .userId("user")
                                        .sessionId(sessionId)
                                        .build())
                        .block(Duration.ofSeconds(10));
                assertEquals(1, server.calls.get());
                assertEquals(1, server.initialized.get(), "successful client must not be retried");
            }
            assertFalse(
                    agent.getToolkit().getToolNames().contains("tickets__search"),
                    "close must release recovered bindings");
        }
    }

    @Test
    void defaultKeepsBestEffortBootstrapWithoutRecovery() throws Exception {
        try (Server server = new Server()) {
            var results = new LinkedBlockingQueue<McpServerRegistrationResult>();
            writeConfig(server, false, 0);
            try (HarnessAgent agent = build(model(), results)) {
                assertEquals(
                        McpServerRegistrationResult.Status.FAILED, awaitResult(results).status());
                server.available.set(true);
                assertNull(results.poll(1600, TimeUnit.MILLISECONDS));
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__search"));
            }
        }
    }

    @Test
    void requiredServerStillFailsFast() throws Exception {
        try (Server server = new Server()) {
            var results = new LinkedBlockingQueue<McpServerRegistrationResult>();
            writeConfig(server, true, 3);
            assertThrows(McpConnectionException.class, () -> build(model(), results));
            assertEquals(McpServerRegistrationResult.Status.FAILED, awaitResult(results).status());
            server.available.set(true);
            assertNull(results.poll(1600, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void closeCancelsPendingRecovery() throws Exception {
        try (Server server = new Server()) {
            var results = new LinkedBlockingQueue<McpServerRegistrationResult>();
            writeConfig(server, false, 3);
            try (HarnessAgent agent = build(model(), results)) {
                assertEquals(
                        McpServerRegistrationResult.Status.FAILED, awaitResult(results).status());
            }
            server.available.set(true);
            assertNull(results.poll(1600, TimeUnit.MILLISECONDS));
            assertEquals(0, server.initialized.get());
        }
    }

    @Test
    void retryBudgetIsBounded() throws Exception {
        try (Server server = new Server()) {
            var results = new LinkedBlockingQueue<McpServerRegistrationResult>();
            writeConfig(server, false, 1);
            try (HarnessAgent agent = build(model(), results)) {
                assertEquals(
                        McpServerRegistrationResult.Status.FAILED, awaitResult(results).status());
                assertEquals(
                        McpServerRegistrationResult.Status.FAILED, awaitResult(results).status());
                server.available.set(true);
                assertNull(results.poll(2500, TimeUnit.MILLISECONDS));
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__search"));
            }
        }
    }

    @Test
    void failureDuringRegistrationDiscoveryAlsoRecovers() throws Exception {
        try (Server server = new Server()) {
            server.available.set(true);
            server.failListNumber.set(3);
            var results = new LinkedBlockingQueue<McpServerRegistrationResult>();
            writeConfig(server, false, 2);
            try (HarnessAgent agent = build(model(), results)) {
                var failure = awaitResult(results);
                assertEquals(3, server.listRequests.get(), "must reach final discovery");
                assertEquals(McpServerRegistrationResult.Status.FAILED, failure.status());
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__search"));
                assertEquals(
                        McpServerRegistrationResult.Status.SUCCESS,
                        awaitResult(results).status(),
                        () -> "Initial failure: " + failure.cause());
                assertTrue(agent.getToolkit().getToolNames().contains("tickets__search"));
                assertEquals(2, server.initialized.get());
            }
        }
    }

    @Test
    void invalidTransportDoesNotRetry() throws Exception {
        var results = new LinkedBlockingQueue<McpServerRegistrationResult>();
        Files.writeString(
                workspace.resolve("tools.json"),
                """
                {"mcpServers": {"invalid": {"transport": "unsupported", "registrationRetryAttempts": 3}}}
                """);
        try (HarnessAgent ignored = build(model(), results)) {
            assertEquals(McpServerRegistrationResult.Status.FAILED, awaitResult(results).status());
            assertNull(results.poll(1600, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void recoveryUsesBuildTimeSelectionAndWorkspacePolicy() throws Exception {
        try (Server server = new Server()) {
            var results = new LinkedBlockingQueue<McpServerRegistrationResult>();
            var config = new McpServerConfig();
            config.setTransport("http");
            config.setUrl(server.url());
            config.setTimeout(Duration.ofSeconds(1));
            config.setInitializationTimeout(Duration.ofSeconds(1));
            config.setPrefixToolNames(true);
            config.setRegistrationRetryAttempts(2);
            var selected = new java.util.ArrayList<>(List.of("search", "delete"));
            config.setEnableTools(selected);
            var deny = new java.util.ArrayList<>(List.of("tickets__delete"));
            var tools = new ToolsConfig();
            tools.setDeny(deny);
            tools.setMcpServers(Map.of("tickets", config));
            try (HarnessAgent agent =
                    HarnessAgent.builder()
                            .name("snapshot")
                            .model(model())
                            .workspace(workspace)
                            .abstractFilesystem(new LocalFilesystem(workspace))
                            .toolsConfig(tools)
                            .mcpServerRegistrationListener(results::add)
                            .build()) {
                assertEquals(
                        McpServerRegistrationResult.Status.FAILED, awaitResult(results).status());
                selected.add("internal");
                deny.clear();
                config.setPrefixToolNames(false);
                server.available.set(true);
                assertEquals(
                        McpServerRegistrationResult.Status.SUCCESS, awaitResult(results).status());
                assertTrue(agent.getToolkit().getToolNames().contains("tickets__search"));
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__delete"));
                assertFalse(agent.getToolkit().getToolNames().contains("tickets__internal"));
                assertFalse(agent.getToolkit().getToolNames().contains("search"));
            }
        }
    }

    private HarnessAgent build(
            Model model, LinkedBlockingQueue<McpServerRegistrationResult> results) {
        return HarnessAgent.builder()
                .name("recovery")
                .model(model)
                .workspace(workspace)
                .abstractFilesystem(new LocalFilesystem(workspace))
                .threadJournalStore(new InMemoryThreadJournalStore())
                .mcpServerRegistrationListener(results::add)
                .build();
    }

    private void writeConfig(Server server, boolean required, int retries) throws IOException {
        Files.writeString(
                workspace.resolve("tools.json"),
                """
                {
                  "deny": ["tickets__delete"],
                  "mcpServers": {
                    "tickets": {
                      "transport": "http", "url": "%s",
                      "required": %s, "prefixToolNames": true,
                      "enableTools": ["search", "delete"],
                      "registrationRetryAttempts": %d,
                      "timeout": "PT10S", "initializationTimeout": "PT10S"
                    }
                  }
                }
                """
                        .formatted(server.url(), required, retries));
    }

    private static McpServerRegistrationResult awaitResult(
            LinkedBlockingQueue<McpServerRegistrationResult> results) throws InterruptedException {
        var result = results.poll(10, TimeUnit.SECONDS);
        assertNotNull(result, "registration attempt did not complete");
        return result;
    }

    private static Model model() {
        Model model = mock(Model.class);
        when(model.getModelName()).thenReturn("stub-model");
        when(model.stream(anyList(), any(), any())).thenReturn(Flux.just(reply()));
        return model;
    }

    private static ChatResponse reply() {
        return new ChatResponse(
                java.util.UUID.randomUUID().toString(),
                List.of(TextBlock.builder().text("ok").build()),
                null,
                Map.of(),
                "stop");
    }

    private static final class Server implements AutoCloseable {
        private final ObjectMapper mapper = new ObjectMapper();
        private final HttpServer server;
        final AtomicBoolean available = new AtomicBoolean();
        final AtomicInteger initialized = new AtomicInteger();
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger listRequests = new AtomicInteger();
        final AtomicInteger failListNumber = new AtomicInteger();

        Server() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/mcp", this::handle);
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/mcp";
        }

        private void handle(HttpExchange exchange) throws IOException {
            try {
                if (!available.get()) {
                    exchange.sendResponseHeaders(503, -1);
                    return;
                }
                if (!"POST".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(405, -1);
                    return;
                }
                JsonNode request = mapper.readTree(exchange.getRequestBody());
                if (!request.has("id")) {
                    exchange.sendResponseHeaders(202, -1);
                    return;
                }
                if ("tools/list".equals(request.path("method").asText())
                        && listRequests.incrementAndGet() == failListNumber.get()) {
                    exchange.sendResponseHeaders(503, -1);
                    return;
                }
                Object result =
                        switch (request.path("method").asText()) {
                            case "initialize" -> {
                                initialized.incrementAndGet();
                                yield Map.of(
                                        "protocolVersion",
                                        request.path("params").path("protocolVersion").asText(),
                                        "capabilities",
                                        Map.of("tools", Map.of()),
                                        "serverInfo",
                                        Map.of("name", "tickets", "version", "1"));
                            }
                            case "tools/list" ->
                                    Map.of(
                                            "tools",
                                            List.of(
                                                    tool("search"),
                                                    tool("delete"),
                                                    tool("internal")));
                            case "tools/call" -> {
                                calls.incrementAndGet();
                                yield Map.of(
                                        "content",
                                        List.of(Map.of("type", "text", "text", "found")),
                                        "isError",
                                        false);
                            }
                            default -> throw new IOException("Unexpected request");
                        };
                byte[] bytes =
                        mapper.writeValueAsBytes(
                                Map.of(
                                        "jsonrpc",
                                        "2.0",
                                        "id",
                                        request.get("id"),
                                        "result",
                                        result));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            } finally {
                exchange.close();
            }
        }

        private static Map<String, Object> tool(String name) {
            return Map.of(
                    "name",
                    name,
                    "description",
                    name,
                    "inputSchema",
                    Map.of("type", "object"),
                    "annotations",
                    Map.of("readOnlyHint", true));
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
