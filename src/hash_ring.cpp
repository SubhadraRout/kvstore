#include "hash_ring.h"

#include "hash.h"

HashRing::HashRing(const std::vector<NodeInfo>& nodes, int vnodes) {
  build(nodes, vnodes);
}

void HashRing::build(const std::vector<NodeInfo>& nodes, int vnodes) {
  ring_.clear();
  node_count_ = 0;
  for (const auto& node : nodes) {
    bool placed = false;
    for (int i = 0; i < vnodes; i++) {
      std::string vnode_key = node.id + "#" + std::to_string(i);
      uint64_t h = hash_string(vnode_key);
      // Resolve hash collisions deterministically by rehashing with a salt.
      uint64_t salt = 1;
      while (ring_.count(h) != 0) {
        h = hash_string(vnode_key + "@" + std::to_string(salt));
        salt++;
      }
      ring_.emplace(h, node.id);
      placed = true;
    }
    if (placed) node_count_++;
  }
}

std::string HashRing::primary(uint64_t h) const {
  if (ring_.empty()) return "";
  auto it = ring_.lower_bound(h);
  if (it == ring_.end()) it = ring_.begin();  // wrap around
  return it->second;
}

std::vector<std::string> HashRing::preference_list(uint64_t h, int n) const {
  std::vector<std::string> result;
  if (ring_.empty() || n <= 0) return result;

  auto it = ring_.lower_bound(h);
  if (it == ring_.end()) it = ring_.begin();

  auto start = it;
  do {
    const std::string& id = it->second;
    bool seen = false;
    for (const auto& x : result) {
      if (x == id) {
        seen = true;
        break;
      }
    }
    if (!seen) {
      result.push_back(id);
      if (static_cast<int>(result.size()) >= n) break;
    }
    ++it;
    if (it == ring_.end()) it = ring_.begin();
  } while (it != start);

  return result;
}

std::vector<std::string> HashRing::preference_list_for_key(const std::string& key, int n) const {
  return preference_list(hash_key(key), n);
}

uint64_t HashRing::hash_key(const std::string& key) {
  return hash_string(key);
}
