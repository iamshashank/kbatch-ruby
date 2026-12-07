# frozen_string_literal: true

module KBatch
  # Pure-Ruby XXH64 (seed 0 by default), bit-identical to github.com/cespare/xxhash/v2 used by Go.
  # Avoids a native extension; uniqueness keys only hash short "type\0canonical-json" strings.
  module XXH64
    P1 = 0x9E3779B185EBCA87
    P2 = 0xC2B2AE3D27D4EB4F
    P3 = 0x165667B19E3779F9
    P4 = 0x85EBCA77C2B2AE63
    P5 = 0x27D4EB2F165667C5
    MASK = 0xFFFFFFFFFFFFFFFF

    module_function

    def digest(input, seed = 0)
      data = input.b
      len = data.bytesize
      pos = 0

      if len >= 32
        v1 = (seed + P1 + P2) & MASK
        v2 = (seed + P2) & MASK
        v3 = seed & MASK
        v4 = (seed - P1) & MASK
        limit = len - 32
        while pos <= limit
          a, b, c, d = data.unpack("Q<4", offset: pos)
          v1 = round(v1, a)
          v2 = round(v2, b)
          v3 = round(v3, c)
          v4 = round(v4, d)
          pos += 32
        end
        h = (rotl(v1, 1) + rotl(v2, 7) + rotl(v3, 12) + rotl(v4, 18)) & MASK
        h = merge_round(h, v1)
        h = merge_round(h, v2)
        h = merge_round(h, v3)
        h = merge_round(h, v4)
      else
        h = (seed + P5) & MASK
      end

      h = (h + len) & MASK

      while pos + 8 <= len
        k1 = round(0, data.unpack1("Q<", offset: pos))
        h ^= k1
        h = (rotl(h, 27) * P1 + P4) & MASK
        pos += 8
      end
      if pos + 4 <= len
        h ^= (data.unpack1("L<", offset: pos) * P1) & MASK
        h = (rotl(h, 23) * P2 + P3) & MASK
        pos += 4
      end
      while pos < len
        h ^= (data.getbyte(pos) * P5) & MASK
        h = (rotl(h, 11) * P1) & MASK
        pos += 1
      end

      h ^= h >> 33
      h = (h * P2) & MASK
      h ^= h >> 29
      h = (h * P3) & MASK
      h ^ (h >> 32)
    end

    def round(acc, input)
      acc = (acc + input * P2) & MASK
      (rotl(acc, 31) * P1) & MASK
    end

    def merge_round(acc, val)
      acc ^= round(0, val)
      (acc * P1 + P4) & MASK
    end

    def rotl(x, r)
      ((x << r) | (x >> (64 - r))) & MASK
    end
  end
end
