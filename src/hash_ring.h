#pragma once
#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "config.h"

// Consistent hash ring with virtual nodes.
// Each physical node is placed at `vnodes` points on a 64-bit ring.
// A key maps to the first virtual node clockwise (lower_bound, wrapping around).
// The preference list is the next N distinct physical nodes clockwise.
class HashRing {
 public:
  HashRing() = default;
  HashRing(const std::vector<NodeInfo>& nodes, int vnodes);

  void build(const std::vector<NodeInfo>& nodes, int vnodes);

  // First (primary) node clockwise from hash h. Empty ring returns "".
  std::string primary(uint64_t h) const;

  // Up to n distinct physical nodes clockwise from h.
  std::vector<std::string> preference_list(uint64_t h, int n) const;

  // Convenience wrapper: hash the key, then get the preference list.
  std::vector<std::string> preference_list_for_key(const std::string& key, int n) const;

  size_t ring_size() const { return ring_.size(); }
  size_t node_count() const { return node_count_; }

  static uint64_t hash_key(const std::string& key);

 private:
  std::map<uint64_t, std::string> ring_;  // hash -> node id, sorted
  size_t node_count_ = 0;
};
