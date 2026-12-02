<?php

declare(strict_types=1);

namespace RespBench\Command\Impl;

use RespBench\Client\BenchmarkClient;
use RespBench\Command\Command;
use RespBench\Command\CommandResult;
use RespBench\Config\CommandConfig;
use RespBench\Engine\KeyGenerator;

/** MGET or MSET with settings.keys_per_call keys; settings.hash_tag puts every key in one slot (as the Java/Go engines). */
final class MultiKeyCommand extends Command
{
    private readonly int $n;
    private readonly string $tag;
    private readonly string $value;

    public function __construct(CommandConfig $config)
    {
        parent::__construct($config);
        $this->n = (int) ($config->settings['keys_per_call'] ?? 10);
        $tag = (string) ($config->settings['hash_tag'] ?? '');
        $this->tag = $tag === '' ? '' : '{' . $tag . '}';
        $this->value = substr(str_repeat('0123456789ABCDEF', intdiv($this->dataSizeBytes, 16) + 1), 0, $this->dataSizeBytes);
    }

    public function execute(BenchmarkClient $client, KeyGenerator $keyGenerator): CommandResult
    {
        $keys = [];
        for ($i = 0; $i < $this->n; $i++) {
            $keys[] = $this->tag . $keyGenerator->nextKey();
        }
        $result = $this->name === 'MGET' ? $client->mget($keys) : $client->mset($keys, $this->value);

        return new CommandResult($this->name, $result->latencyMicros, $result->isSuccess());
    }
}
