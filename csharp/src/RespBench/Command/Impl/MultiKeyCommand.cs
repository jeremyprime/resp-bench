using System.Text;
using System.Text.Json;
using RespBench.Client;
using RespBench.Config;
using RespBench.Engine;

namespace RespBench.Command.Impl;

/// MGET or MSET with settings.keys_per_call keys; settings.hash_tag puts every key in one slot (as the Java/Go engines).
public class MultiKeyCommand : ICommand
{
    private double _weight = 1.0;
    private int _n = 10;
    private byte[] _tag = Array.Empty<byte>();
    private byte[] _value = Array.Empty<byte>();

    public MultiKeyCommand(string name) => Name = name;

    public string Name { get; }
    public string Description => Name + " keys";
    public double Weight => _weight;

    public void Configure(CommandConfig config)
    {
        _weight = config.Weight;
        if (config.Settings?.TryGetValue("keys_per_call", out var n) == true)
            _n = n is JsonElement e ? e.GetInt32() : Convert.ToInt32(n);
        if (config.Settings?.TryGetValue("hash_tag", out var t) == true && t?.ToString() is { Length: > 0 } tag)
            _tag = Encoding.UTF8.GetBytes("{" + tag + "}");
        if (Name == "MSET")
        {
            _value = new byte[config.GetDataSizeBytesOrDefault(64)];
            Random.Shared.NextBytes(_value);
        }
    }

    public async Task<CommandResult> Execute(IBenchmarkClient client, KeyGenerator keyGenerator)
    {
        var keys = new byte[_n][];
        for (int i = 0; i < _n; i++)
        {
            byte[] k = keyGenerator.NextKey();
            keys[i] = _tag.Length == 0 ? k : [.. _tag, .. k];
        }
        try
        {
            var r = Name == "MGET" ? await client.MGet(keys).ConfigureAwait(false)
                                   : await client.MSet(keys, _value).ConfigureAwait(false);
            return CommandResult.SuccessResult(Name, r.LatencyMicros);
        }
        catch (Exception e)
        {
            return CommandResult.Failure(Name, 0, e.Message);
        }
    }
}
