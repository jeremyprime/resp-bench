/*
 * Copyright 2025 the original author or authors.
 */
package io.valkey.javabenchmark.command.impl;

import io.valkey.javabenchmark.client.BenchmarkClient;
import io.valkey.javabenchmark.config.CommandConfig;
import io.valkey.javabenchmark.engine.KeyGenerator;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;

/**
 * MSET command implementation (every key gets the same {@code data_size_bytes} value).
 */
public class MSetCommand extends MultiKeyCommand {
    private byte[] valueBuffer;

    @Override
    public String getName() { return "MSET"; }

    @Override
    public String getDescription() { return "MSET key value [key value ...]"; }

    @Override
    public void configure(CommandConfig config) {
        super.configure(config);
        valueBuffer = new byte[config.getDataSizeBytesOrDefault(256)];
        ThreadLocalRandom.current().nextBytes(valueBuffer);
    }

    @Override
    public CompletableFuture<CommandResult> execute(BenchmarkClient client, KeyGenerator keyGenerator) {
        return client.mset(nextKeys(keyGenerator), valueBuffer)
                .thenApply(timedResult ->
                    CommandResult.success("MSET", timedResult.getLatencyMicros()))
                .exceptionally(e ->
                    CommandResult.failure("MSET", 0, e.getMessage()));
    }
}
