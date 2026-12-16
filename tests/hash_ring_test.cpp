#include <gtest/gtest.h>

#include <cmath>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "hash.h"
#include "hash_ring.h"

namespace {

std::vector<NodeInfo> make_nodes(int n) {
  std::vector<NodeInfo> nodes;
  for (int i = 0; i < n; i++) {
    NodeInfo info;
    info.id = std::string(1, static_cast<char>('A' + i));
    info.host = "127.0.0.1";
    info.port = 7001 + i;
    nodes.push_back(info);
  }
  return nodes;
}

}  // namespace

TEST(Murmur3, KnownVectors) {
  // Reference values for MurmurHash3_x64_128 (seed 0), lower 64 bits.
  EXPECT_EQ(hash_string("hello"), 0xcbd8a7b341bd9b02ULL);
  EXPECT_EQ(hash_string(""), 0ULL);
  // Deterministic across calls and sensitive to tiny changes.
  EXPECT_EQ(hash_string("key:1"), hash_string("key:1"));
  EXPECT_NE(hash_string("key:1"), hash_string("key:2"));
}

TEST(HashRing, RingSizeAndDeterminism) {
  auto nodes = make_nodes(3);
  HashRing ring(nodes, 150);
  EXPECT_EQ(ring.ring_size(), 450u);
  EXPECT_EQ(ring.node_count(), 3u);
  EXPECT_EQ(ring.primary(12345), ring.primary(12345));
}

TEST(HashRing, PreferenceListHasDistinctNodes) {
  auto nodes = make_nodes(3);
  HashRing ring(nodes, 150);
  uint64_t h = HashRing::hash_key("user:42");
  auto pref = ring.preference_list_for_key("user:42", 3);
  ASSERT_EQ(pref.size(), 3u);
  EXPECT_EQ(pref[0], ring.primary(h));
  std::set<std::string> uniq(pref.begin(), pref.end());
  EXPECT_EQ(uniq.size(), 3u);

  auto pref1 = ring.preference_list_for_key("user:42", 1);
  ASSERT_EQ(pref1.size(), 1u);
  EXPECT_EQ(pref1[0], pref[0]);

  // Asking for more replicas than there are nodes returns all nodes.
  auto pref5 = ring.preference_list_for_key("user:42", 5);
  EXPECT_EQ(pref5.size(), 3u);
}

TEST(HashRing, PrimaryWorksForAllHashValues) {
  auto nodes = make_nodes(3);
  HashRing ring(nodes, 100);
  std::set<std::string> seen;
  for (uint64_t h : {0ULL, 1ULL, 42ULL, 0x7fffffffffffffffULL, 0xffffffffffffffffULL}) {
    std::string p = ring.primary(h);
    EXPECT_FALSE(p.empty());
    seen.insert(p);
  }
  EXPECT_FALSE(seen.empty());
}

TEST(HashRing, VirtualNodesSpreadKeysEvenly) {
  auto nodes = make_nodes(3);
  const int vnodes = 200;
  HashRing ring(nodes, vnodes);
  std::map<std::string, int> counts;
  const int kKeys = 30000;
  for (int i = 0; i < kKeys; i++) {
    counts[ring.primary(HashRing::hash_key("key-" + std::to_string(i)))]++;
  }
  double expected = 1.0 / 3.0;
  for (const auto& n : nodes) {
    double share = static_cast<double>(counts[n.id]) / kKeys;
    // With 200 vnodes per node the standard deviation is about 3.3%.
    EXPECT_NEAR(share, expected, 0.09) << "node " << n.id << " share=" << share;
  }
}

TEST(HashRing, AddingNodeMovesAboutOneOverNKeys) {
  auto n3 = make_nodes(3);
  auto n4 = make_nodes(4);
  HashRing r3(n3, 150), r4(n4, 150);
  const int kKeys = 20000;
  int moved = 0;
  for (int i = 0; i < kKeys; i++) {
    uint64_t h = HashRing::hash_key("k" + std::to_string(i));
    if (r3.primary(h) != r4.primary(h)) moved++;
  }
  double frac = static_cast<double>(moved) / kKeys;
  // Expected 1/4 = 25% of keys move to the new node.
  EXPECT_GT(frac, 0.18);
  EXPECT_LT(frac, 0.32);
}

TEST(HashRing, RemovingNodeOnlyMovesKeysItOwned) {
  auto n4 = make_nodes(4);
  auto n3 = make_nodes(3);  // A, B, C -> removed D
  HashRing r4(n4, 150), r3(n3, 150);
  int stayed = 0, moved = 0;
  for (int i = 0; i < 5000; i++) {
    uint64_t h = HashRing::hash_key("key" + std::to_string(i));
    std::string before = r4.primary(h);
    std::string after = r3.primary(h);
    if (before == "D") {
      moved++;
    } else if (before == after) {
      stayed++;
    }
  }
  EXPECT_GT(stayed, 0);
  EXPECT_GT(moved, 0);
  // Only keys owned by D moved; keys on A/B/C keep their primary.
  for (int i = 0; i < 5000; i++) {
    uint64_t h = HashRing::hash_key("key" + std::to_string(i));
    if (r4.primary(h) != "D") {
      EXPECT_EQ(r4.primary(h), r3.primary(h));
    }
  }
}
