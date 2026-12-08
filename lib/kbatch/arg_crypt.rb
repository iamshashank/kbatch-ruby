# frozen_string_literal: true

require "base64"
require "openssl"
require "securerandom"

module KBatch
  # Encrypts job arguments at rest (Kafka, Redis, DLT) with AES-256-GCM. Wire-compatible with
  # kbatch-go's argcrypt package:
  #
  #   "args": { "_kbe": "v1.<key id>.<base64url(nonce || ciphertext || tag)>" }
  #
  # Keys come from KBATCH_ENCRYPTION_KEYS ("<id>:<base64 32-byte key>,<id>:<base64 key>"): the FIRST
  # key encrypts new jobs, every key can decrypt. Rotate by prepending a new key, deploying, waiting
  # for old jobs to drain, then dropping the old key.
  #
  # NOT protected: error messages / backtraces / DLT error_message are plaintext (do not put secrets
  # in exceptions) and uniqueness fingerprints are a non-cryptographic hash of the plaintext args.
  class ArgCrypt
    MARKER = "_kbe"
    ENV_KEYS = "KBATCH_ENCRYPTION_KEYS"
    VERSION = "v1"
    KEY_LEN = 32
    NONCE_LEN = 12
    TAG_LEN = 16

    class Error < KBatch::Error; end
    class NoKeys < Error; end
    class UnknownKey < Error; end
    class Malformed < Error; end

    attr_reader :current

    def key_ids
      @keys.keys
    end

    def self.from_env(env = ENV)
      spec = env[ENV_KEYS].to_s
      spec.strip.empty? ? nil : parse(spec)
    end

    def self.parse(spec)
      keys = {}
      current = nil
      spec.to_s.split(",").map(&:strip).reject(&:empty?).each do |part|
        id, b64 = part.split(":", 2)
        raise Error, "bad key entry #{part.inspect}, want <id>:<base64 key>" if id.to_s.empty? || b64.to_s.empty? || id =~ /[. ]/

        raw = decode64(b64)
        raise Error, "key #{id.inspect} must be #{KEY_LEN} bytes, got #{raw.bytesize}" unless raw.bytesize == KEY_LEN
        raise Error, "duplicate key id #{id.inspect}" if keys.key?(id)

        keys[id] = raw
        current ||= id
      end
      raise NoKeys, "no encryption keys configured (set #{ENV_KEYS})" if current.nil?

      new(keys, current)
    end

    def self.generate_key
      Base64.strict_encode64(SecureRandom.random_bytes(KEY_LEN))
    end

    def self.encrypted?(args)
      args.is_a?(Hash) && args.size == 1 && args[MARKER].is_a?(String)
    end

    def self.decode64(str)
      s = str.to_s.strip.tr("-_", "+/")
      s += "=" * ((4 - (s.length % 4)) % 4)
      Base64.decode64(s)
    end

    def initialize(keys, current)
      @keys = keys.freeze
      @current = current
    end

    def encrypt(args)
      return args if self.class.encrypted?(args)

      cipher = OpenSSL::Cipher.new("aes-256-gcm").encrypt
      cipher.key = @keys.fetch(@current)
      nonce = SecureRandom.random_bytes(NONCE_LEN)
      cipher.iv = nonce
      cipher.auth_data = aad(@current)
      ct = cipher.update(Oj.dump(args || {}, mode: :compat)) + cipher.final
      blob = nonce + ct + cipher.auth_tag(TAG_LEN)
      { MARKER => "#{VERSION}.#{@current}.#{Base64.urlsafe_encode64(blob, padding: false)}" }
    end

    def decrypt(args)
      return args unless self.class.encrypted?(args)

      ver, kid, payload = args[MARKER].split(".", 3)
      raise Malformed, "malformed encrypted payload" unless ver == VERSION && kid && payload

      key = @keys[kid] or raise UnknownKey, "payload encrypted with unknown key id #{kid.inspect}"
      blob = self.class.decode64(payload)
      raise Malformed, "malformed encrypted payload" if blob.bytesize < NONCE_LEN + TAG_LEN

      nonce = blob.byteslice(0, NONCE_LEN)
      tag = blob.byteslice(-TAG_LEN, TAG_LEN)
      ct = blob.byteslice(NONCE_LEN, blob.bytesize - NONCE_LEN - TAG_LEN)
      cipher = OpenSSL::Cipher.new("aes-256-gcm").decrypt
      cipher.key = key
      cipher.iv = nonce
      cipher.auth_tag = tag
      cipher.auth_data = aad(kid)
      Oj.load(cipher.update(ct) + cipher.final, mode: :compat)
    rescue OpenSSL::Cipher::CipherError
      raise Error, "decrypt failed (wrong key or tampered payload)"
    end

    private

    def aad(kid)
      "kbatch:#{VERSION}:#{kid}"
    end
  end
end
