#pragma once
#include <cstddef>
#include <cstdint>

// Standard IEEE CRC-32 (polynomial 0xEDB88320), used to detect torn WAL records.
uint32_t crc32(const void* data, size_t len, uint32_t seed = 0);
