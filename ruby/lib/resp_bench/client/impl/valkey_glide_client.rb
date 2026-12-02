# frozen_string_literal: true

require "valkey"

module RespBench
  module Client
    module Impl
      # Benchmark client implementation using valkey-glide-ruby gem.
      # valkey-glide-ruby is a drop-in replacement for redis-rb,
      # using the Valkey class instead of Redis.
      class ValkeyGlideClient < BenchmarkClient
        def initialize
          @client = nil
          @config = nil
        end

        def connect(host, port, config)
          @config = config

          # No `timeout:`: valkey-glide-rb reads it in seconds (default 5.0), so the old 500 meant 500 s.
          options = {
            host: host,
            port: port
          }

          # Handle TLS configuration
          if config.tls
            options[:ssl] = true
            options[:ssl_params] = build_ssl_params(config.tls)
          end

          # Handle authentication
          if config.auth
            options[:password] = config.auth["password"] if config.auth["password"]
            options[:username] = config.auth["username"] if config.auth["username"]
          end

          # Create client based on mode
          @client = case config.mode
                    when "cluster"
                      # valkey-glide-rb ignores redis-rb's `cluster:` option (it then dials 127.0.0.1:6379)
                      Valkey.new(nodes: [{ host: host, port: port }], cluster_mode: true, **options.except(:host, :port))
                    else
                      Valkey.new(**options)
                    end
        end

        def connected?
          return false unless @client

          begin
            @client.ping == "PONG"
          rescue StandardError
            false
          end
        end

        def ping
          measure { @client.ping }
        end

        def get(key)
          measure { @client.get(key) }
        end

        def set(key, value)
          measure { @client.set(key, value) }
        end

        def mget(keys)
          measure { @client.mget(*keys) }
        end

        def mset(keys, value)
          kv = keys.flat_map { |k| [k, value] }
          measure { @client.mset(*kv) }
        end

        def del(key)
          measure { @client.del(key) }
        end

        def close
          @client&.close
          @client = nil
        end

        def driver_version
          # Report the installed gem version (e.g. "1.1.0.pre.rc2"), i.e. the
          # exact value the Gemfile pinned. Valkey::VERSION can use a different
          # spelling for prereleases ("1.1.0-rc2"), so it is only a fallback.
          Gem.loaded_specs["valkey-glide-rb"]&.version&.to_s || Valkey::VERSION
        end

        private

        def build_ssl_params(tls_config)
          params = {}
          params[:ca_file] = tls_config["ca_cert_path"] if tls_config["ca_cert_path"]
          params[:cert] = OpenSSL::X509::Certificate.new(File.read(tls_config["cert_path"])) if tls_config["cert_path"]
          params[:key] = OpenSSL::PKey::RSA.new(File.read(tls_config["key_path"])) if tls_config["key_path"]
          params[:verify_mode] = tls_config["verify_peer"] ? OpenSSL::SSL::VERIFY_PEER : OpenSSL::SSL::VERIFY_NONE
          params
        end
      end
    end
  end
end
