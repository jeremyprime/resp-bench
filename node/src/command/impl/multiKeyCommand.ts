/**
 * MGET/MSET with `settings.keys_per_call` keys per call and an optional
 * `settings.hash_tag` that puts every key in one cluster slot (as the Java engine).
 */

import type { BenchmarkClient } from '../../client/benchmarkClient.js';
import type { TimedResult } from '../../client/timedResult.js';
import type { CommandConfig } from '../../config/commandConfig.js';
import type { Command, CommandResult } from '../command.js';
import { SetCommand } from './setCommand.js';

abstract class MultiKeyCommand implements Command {
  abstract readonly name: string;
  readonly weight: number;
  readonly usesKey = true;
  private readonly keysPerCall: number;
  private readonly tag: string;

  constructor(config: CommandConfig) {
    this.weight = config.weight;
    this.keysPerCall = Number(config.settings['keys_per_call'] ?? 10);
    const tag = config.settings['hash_tag'];
    this.tag = tag ? `{${String(tag)}}` : '';
  }

  nextKeys(keyGen: { nextKey(): string }): string[] {
    const keys = new Array<string>(this.keysPerCall);
    for (let i = 0; i < this.keysPerCall; i++) keys[i] = this.tag + keyGen.nextKey();
    return keys;
  }

  protected abstract call(client: BenchmarkClient, keys: string[]): Promise<TimedResult<unknown>>;

  async execute(client: BenchmarkClient, key: string | string[]): Promise<CommandResult> {
    const result = await this.call(client, key as string[]);
    return {
      commandName: this.name,
      latencyMicros: result.latencyMicros,
      success: result.error === undefined,
      ...(result.error ? { errorMessage: result.error.message } : {}),
    };
  }
}

function unsupported(name: string): never {
  throw new Error(`driver does not support ${name}`);
}

export class MGetCommand extends MultiKeyCommand {
  readonly name = 'MGET';
  protected call(client: BenchmarkClient, keys: string[]): Promise<TimedResult<unknown>> {
    return client.mget ? client.mget(keys) : unsupported(this.name);
  }
}

export class MSetCommand extends MultiKeyCommand {
  readonly name = 'MSET';
  private readonly value: Buffer;

  constructor(config: CommandConfig) {
    super(config);
    this.value = SetCommand.generateValue(config.dataSizeBytes);
  }

  protected call(client: BenchmarkClient, keys: string[]): Promise<TimedResult<unknown>> {
    const entries: Record<string, Buffer> = {};
    for (const k of keys) entries[k] = this.value;
    return client.mset ? client.mset(entries) : unsupported(this.name);
  }
}
