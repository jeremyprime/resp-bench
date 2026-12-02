/*
 * Copyright 2025 the original author or authors.
 */
package io.valkey.javabenchmark.command.impl;

import io.valkey.javabenchmark.client.BenchmarkClient;
import io.valkey.javabenchmark.engine.KeyGenerator;

import java.util.concurrent.CompletableFuture;

/**
 * MGET command implementation.
 */
public class MGetCommand extends MultiKeyCommand {

    @Override
    public String getName() { return "MGET"; }

    @Override
    public String getDescription() { return "MGET key [key ...]"; }

    @Override
    public CompletableFuture<CommandResult> execute(BenchmarkClient client, KeyGenerator keyGenerator) {
        return client.mget(nextKeys(keyGenerator))
                .thenApply(timedResult ->
                    CommandResult.success("MGET", timedResult.getLatencyMicros()))
                .exceptionally(e ->
                    CommandResult.failure("MGET", 0, e.getMessage()));
    }
}
