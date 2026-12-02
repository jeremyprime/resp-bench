# frozen_string_literal: true

module RespBench
  module Command
    module Impl
      # MGET or MSET with settings.keys_per_call keys; settings.hash_tag puts every key in one slot (as the Java/Go engines).
      class MultiKeyCommand < Command
        def initialize(config)
          super
          s = config.settings || {}
          @n = (s[:keys_per_call] || s["keys_per_call"] || 10).to_i
          tag = s[:hash_tag] || s["hash_tag"]
          @tag = tag.to_s.empty? ? "" : "{#{tag}}"
          @value = ("0123456789ABCDEF" * ((@data_size_bytes / 16) + 1))[0, @data_size_bytes] if @name == "MSET"
        end

        def execute(client, key_generator)
          keys = Array.new(@n) { @tag + key_generator.next_key }
          result = @name == "MGET" ? client.mget(keys) : client.mset(keys, @value)
          CommandResult.new(command_name: @name, latency_micros: result.latency_micros, success: result.success?)
        end
      end
    end
  end
end
