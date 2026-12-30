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

import io.agentscope.core.tool.Toolkit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Owns bounded recovery of optional MCP servers whose initial discovery failed.
 * No worker is started until the Harness has successfully constructed its live toolkit.
 */
public final class McpRegistrationRecovery implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(McpRegistrationRecovery.class);
    private final Set<String> ownedClients = new LinkedHashSet<>();
    private int remainingServers;
    private final Map<String, McpServerConfig> pending = new LinkedHashMap<>();
    private final ToolsConfig policy;
    private final McpServerRegistrationListener listener;
    private ScheduledThreadPoolExecutor worker;
    private Toolkit toolkit;
    private boolean closed;

    private McpRegistrationRecovery(ToolsConfig config, McpServerRegistrationListener listener) {
        this.listener = listener;
        policy = new ToolsConfig();
        policy.setAllow(config.getAllow() == null ? null : new ArrayList<>(config.getAllow()));
        policy.setDeny(config.getDeny() == null ? null : new ArrayList<>(config.getDeny()));
        policy.setDefaultToolsEnabled(config.isDefaultToolsEnabled());
        policy.setStrictAllow(config.isStrictAllow());
        Map<String, McpServerConfig> servers = new LinkedHashMap<>();
        if (config.getMcpServers() != null) {
            config.getMcpServers()
                    .forEach(
                            (name, server) -> {
                                if (server != null && name != null) {
                                    McpServerConfig prefixPolicy = new McpServerConfig();
                                    prefixPolicy.setPrefixToolNames(server.isPrefixToolNames());
                                    servers.put(name, prefixPolicy);
                                }
                            });
        }
        policy.setMcpServers(servers);
    }

    public static McpRegistrationRecovery register(
            Toolkit toolkit, ToolsConfig config, McpServerRegistrationListener listener) {
        McpRegistrationRecovery recovery = new McpRegistrationRecovery(config, listener);
        McpServerRegistrar.register(
                toolkit,
                config.getMcpServers(),
                listener,
                name -> true,
                (name, server) -> {
                    if (!server.isRequired() && server.getRegistrationRetryAttempts() > 0) {
                        recovery.pending.put(name, server.snapshot());
                    }
                },
                name -> {});
        return recovery;
    }

    /** Recovered clients belong to the live toolkit rather than its construction-time source. */
    public synchronized void start(Toolkit liveToolkit) {
        if (closed || worker != null || pending.isEmpty()) {
            return;
        }
        toolkit = liveToolkit;
        worker =
                new ScheduledThreadPoolExecutor(
                        1,
                        r -> {
                            Thread thread = new Thread(r, "harness-mcp-registration-recovery");
                            thread.setDaemon(true);
                            return thread;
                        });
        worker.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        remainingServers = pending.size();
        pending.forEach((name, config) -> schedule(name, config, 1));
        pending.clear();
    }

    private void schedule(String name, McpServerConfig config, int attempt) {
        long delaySeconds = Math.min(30, 1L << Math.min(5, attempt - 1));
        worker.schedule(() -> recover(name, config, attempt), delaySeconds, TimeUnit.SECONDS);
    }

    private void recover(String name, McpServerConfig config, int attempt) {
        // Application callbacks can wait for another thread to close the Harness.
        // Settle ownership and scheduling under the lock, then invoke them in order.
        var callbacks = new ArrayList<Runnable>(2);
        attemptRegistration(name, config, attempt, callbacks);
        callbacks.forEach(Runnable::run);
    }

    private synchronized void attemptRegistration(
            String name, McpServerConfig config, int attempt, ArrayList<Runnable> callbacks) {
        if (closed) {
            return;
        }
        var registration = config.snapshot();
        var handler = config.getConnectionFailureHandler();
        if (handler != null) {
            registration.setConnectionFailureHandler(
                    failure -> callbacks.add(() -> handler.accept(failure)));
        }
        AtomicBoolean discoveryFailed = new AtomicBoolean();
        boolean rescheduled = false;
        try {
            McpServerRegistrar.register(
                    toolkit,
                    Map.of(name, registration),
                    result ->
                            callbacks.add(
                                    () -> McpServerRegistrar.notifyListener(listener, result)),
                    tool -> ToolFilter.isAllowed(tool, policy),
                    (ignored, server) -> discoveryFailed.set(true),
                    ownedClients::add);
            if (!closed
                    && discoveryFailed.get()
                    && attempt < config.getRegistrationRetryAttempts()) {
                schedule(name, config, attempt + 1);
                rescheduled = true;
            }
        } finally {
            if (!rescheduled && --remainingServers == 0) {
                worker.shutdown();
            }
        }
    }

    /**
     * Waits for an in-flight registration to settle, then stops pending retries and closes the
     * clients owned by the live toolkit. A retry cannot publish after this method returns.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (worker != null) {
            worker.shutdown();
        }
        pending.clear();
        for (String name : ownedClients) {
            try {
                toolkit.removeMcpClient(name).block();
            } catch (RuntimeException e) {
                log.warn(
                        "Recovered MCP client '{}' cleanup failed ({})",
                        name,
                        e.getClass().getSimpleName());
            }
        }
        ownedClients.clear();
    }
}
