/*
 * Copyright 2025 the original author or authors.
 */
package io.valkey.javabenchmark.command.impl;

import io.valkey.javabenchmark.command.Command;
import io.valkey.javabenchmark.config.CommandConfig;
import io.valkey.javabenchmark.engine.KeyGenerator;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Shared config for MGET/MSET: {@code settings.keys_per_call} keys per call, and an optional
 * {@code settings.hash_tag} that puts every key in one cluster slot.
 */
abstract class MultiKeyCommand implements Command {
    protected double weight = 1.0;
    protected int keysPerCall = 10;
    private byte[] tagPrefix;

    @Override
    public void configure(CommandConfig config) {
        this.weight = config.getWeight();
        Map<String, Object> settings = config.getSettings();
        if (settings != null) {
            Object n = settings.get("keys_per_call");
            if (n != null) {
                keysPerCall = n instanceof Number ? ((Number) n).intValue() : Integer.parseInt(n.toString());
            }
            Object tag = settings.get("hash_tag");
            if (tag != null && !tag.toString().isEmpty()) {
                tagPrefix = ("{" + tag + "}").getBytes(StandardCharsets.UTF_8);
            }
        }
    }

    protected byte[][] nextKeys(KeyGenerator keyGenerator) {
        byte[][] keys = new byte[keysPerCall][];
        for (int i = 0; i < keysPerCall; i++) {
            byte[] key = keyGenerator.nextKey();
            if (tagPrefix != null) {
                byte[] tagged = new byte[tagPrefix.length + key.length];
                System.arraycopy(tagPrefix, 0, tagged, 0, tagPrefix.length);
                System.arraycopy(key, 0, tagged, tagPrefix.length, key.length);
                key = tagged;
            }
            keys[i] = key;
        }
        return keys;
    }

    @Override
    public double getWeight() { return weight; }
}
