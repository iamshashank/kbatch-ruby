# frozen_string_literal: true

require "stringio"
require "zlib"
require "oj"
require_relative "xxh64"

module KBatch
  module Codec
    GZIP_THRESHOLD_BYTES = 256

    module_function

    def gzipped?(bytes)
      return false if bytes.nil? || bytes.bytesize < 2

      bytes.getbyte(0) == 0x1F && bytes.getbyte(1) == 0x8B
    end

    def encode_for_redis(raw_str)
      b = raw_str.b
      return b if b.bytesize < GZIP_THRESHOLD_BYTES || gzipped?(b)

      io = StringIO.new("".b)
      gz = Zlib::GzipWriter.new(io, Zlib::BEST_SPEED)
      gz.write(b)
      gz.close
      compressed = io.string.b
      compressed.bytesize < b.bytesize ? compressed : b
    end

    def maybe_gunzip(bytes)
      return "" if bytes.nil?

      b = bytes.b
      return b unless gzipped?(b)

      Zlib::GzipReader.new(StringIO.new(b)).read
    end

    def dump_json(obj)
      Oj.dump(stringify_deep(obj), mode: :compat)
    end

    def load_json(bytes)
      raw = maybe_gunzip(bytes)
      Oj.load(raw, mode: :strict)
    end

    def stringify_deep(val)
      case val
      when Hash
        out = {}
        val.each { |k, v| out[k.to_s] = stringify_deep(v) }
        out
      when Array
        val.map { |v| stringify_deep(v) }
      when Symbol
        val.to_s
      else
        val
      end
    end
  end

  # Byte-for-byte cross-runtime uniqueness parity with Go protocol.UniqDigest:
  #  - Deep lexicographic key sorting
  #  - Compact JSON without HTML escaping (Oj mode: :compat)
  #  - Dual XXHash64 little-endian 16-byte binary key ("kb:uniq:" + 16 raw bytes)
  module Uniq
    SALT_V1 = "\x00uniq_salt_v1".b

    ACQUIRE_LUA = File.read(File.expand_path("lua/acquire_uniq.lua", __dir__)).freeze
    RELEASE_LUA = File.read(File.expand_path("lua/release_uniq.lua", __dir__)).freeze

    module_function

    # Signed 64-bit base-10 integer owner token (byte-identical to Go protocol.UniqOwnerToken).
    # Stored inline via Redis OBJ_ENCODING_INT with zero extra sds string allocation.
    def owner_token(job_id)
      [XXH64.digest(job_id.to_s.b)].pack("Q<").unpack1("q<").to_s
    end

    def format_ack_arg(hex_fp, job_id, uniq_mode = nil)
      rkey = redis_key_from_hex(hex_fp)
      return "" unless rkey
      return rkey if job_id.to_s.empty?

      tok = owner_token(job_id)
      uniq_mode.to_s == Keys::UNIQ_WHILE_EXECUTING ? "#{rkey}E:#{tok}".b : "#{rkey}#{tok}".b
    end

    def canonical_json(args)
      return "{}" if args.nil?

      Oj.dump(deep_sort(args), mode: :compat)
    end

    def deep_sort(val)
      case val
      when Hash
        sorted = {}
        val.keys.map(&:to_s).sort.each do |k|
          orig = val.key?(k) ? val[k] : val[k.to_sym]
          sorted[k] = deep_sort(orig)
        end
        sorted
      when Array
        val.map { |item| deep_sort(item) }
      when Symbol
        val.to_s
      else
        val
      end
    end

    # Returns [raw_16_bytes, hex_32_str]
    def digest(job_type, args)
      canon = canonical_json(args || {})
      mat = +"#{job_type}\x00#{canon}".b
      h1 = XXH64.digest(mat)
      h2 = XXH64.digest(mat + SALT_V1)
      raw = [h1, h2].pack("Q<Q<")
      [raw, raw.unpack1("H*")]
    end

    def redis_key_from_raw(raw16)
      Keys::KEY_UNIQ_PREFIX + raw16.b
    end

    def redis_key_from_hex(hex_fp)
      return nil unless hex_fp.is_a?(String) && hex_fp.bytesize == 32

      raw = [hex_fp].pack("H*")
      return nil unless raw.bytesize == 16

      redis_key_from_raw(raw)
    end
  end
end
