#pragma once
#include <cstddef>
#include <cstdint>
#include <string>

// MurmurHash3_x64_128 (lower 64 bits returned). Stable across platforms,
// unlike std::hash. Used for the hash ring and key placement.
uint64_t murmur3_64(const void* key, size_t len, uint64_t seed = 0);
uint64_t hash_string(const std::string& s, uint64_t seed = 0);
