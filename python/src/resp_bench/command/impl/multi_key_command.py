"""MGET/MSET with ``settings.keys_per_call`` keys per call and an optional
``settings.hash_tag`` that puts every key in one cluster slot (as the Java engine)."""

from __future__ import annotations

from typing import List

from ...client.benchmark_client import AsyncBenchmarkClient
from ...config.command_config import CommandConfig
from ..command import Command, CommandResult
from .set_command import SetCommand


class _MultiKeyCommand(Command):
    def __init__(self, config: CommandConfig) -> None:
        super().__init__(config)
        self._keys_per_call = int(config.settings.get("keys_per_call", 10))
        tag = config.settings.get("hash_tag")
        self._tag = f"{{{tag}}}" if tag else ""

    def next_key(self, key_gen) -> List[str]:
        return [self._tag + key_gen.next_key() for _ in range(self._keys_per_call)]


class MGetCommand(_MultiKeyCommand):
    async def execute(self, client: AsyncBenchmarkClient, key: List[str]) -> CommandResult:
        result = await client.mget(key)
        return CommandResult(self.name, result.latency_micros, result.success)


class MSetCommand(_MultiKeyCommand):
    def __init__(self, config: CommandConfig) -> None:
        super().__init__(config)
        self._value = SetCommand._generate_value(self._data_size_bytes)

    async def execute(self, client: AsyncBenchmarkClient, key: List[str]) -> CommandResult:
        result = await client.mset({k: self._value for k in key})
        return CommandResult(self.name, result.latency_micros, result.success)
