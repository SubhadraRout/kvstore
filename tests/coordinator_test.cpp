#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "config.h"
#include "coordinator.h"
#include "failure_detector.h"
#include "storage.h"

namespace fs = std::filesystem;

namespace {

struct TempDir {
  std::string path;
  TempDir() {
    static std::atomic<int> counter{0};
    auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
    path = (fs::temp_directory_path() /
            ("kvstore_coord_test_" + std::to_string(stamp) + "_" + std::to_string(counter++)))
               .string();
    fs::create_directories(path);
  }
  ~TempDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
};

// In-memory stand-in for remote replicas B and C.
class MockTransport : public ReplicaTransport {
 public:
  enum Mode { Normal, Fail, Timeout };
  struct NodeState {
    Mode mode = Normal;
    std::map<std::string, Entry> data;
    int calls = 0;
  };

  std::map<std::string, NodeState> nodes;
  mutable std::mutex mu;

  void reset_calls() {
    std::lock_guard<std::mutex> lk(mu);
    for (auto& kv : nodes) kv.second.calls = 0;
  }
  int calls(const std::string& id) {
    std::lock_guard<std::mutex> lk(mu);
    return nodes[id].calls;
  }
  void set_mode(const std::string& id, Mode m) {
    std::lock_guard<std::mutex> lk(mu);
    nodes[id].mode = m;
  }
  std::optional<Entry> peek(const std::string& id, const std::string& key) {
    std::lock_guard<std::mutex> lk(mu);
    auto it = nodes[id].data.find(key);
    if (it == nodes[id].data.end()) return std::nullopt;
    return it->second;
  }
  void poke(const std::string& id, const std::string& key, const Entry& e) {
    std::lock_guard<std::mutex> lk(mu);
    nodes[id].data[key] = e;
  }

  std::string send(const NodeInfo& node, const std::string& request, int, bool& ok,
                   bool& timed_out) override {
    std::lock_guard<std::mutex> lk(mu);
    auto& ns = nodes[node.id];
    ns.calls++;
    if (ns.mode == Timeout) {
      ok = false;
      timed_out = true;
      return "";
    }
    if (ns.mode == Fail) {
      ok = false;
      timed_out = false;
      return "";
    }
    ok = true;
    timed_out = false;

    size_t sp = request.find(' ');
    std::string cmd = request.substr(0, sp);
    std::string rest = sp == std::string::npos ? "" : request.substr(sp + 1);
    if (cmd == "REPLICA_PUT" || cmd == "REPLICA_DELETE") {
      std::string key, value, node_id;
      uint64_t ts = 0;
      bool is_delete = (cmd == "REPLICA_DELETE");
      bool parsed = is_delete ? parse_replica_delete(rest, key, ts, node_id)
                              : parse_replica_write(rest, key, value, ts, node_id);
      if (!parsed) return "ERR_BAD_COMMAND";
      Entry e;
      e.value = is_delete ? "" : value;
      e.timestamp = ts;
      e.node_id = node_id;
      e.tombstone = is_delete;
      auto it = ns.data.find(key);
      if (it == ns.data.end() || version_newer(e, it->second)) ns.data[key] = e;
      return "OK " + std::to_string(ts);
    }
    if (cmd == "REPLICA_GET") {
      auto it = ns.data.find(rest);
      if (it == ns.data.end()) return "NOT_FOUND";
      const Entry& e = it->second;
      if (e.tombstone) return "TOMBSTONE " + std::to_string(e.timestamp) + " " + e.node_id;
      return "VALUE " + e.value + " " + std::to_string(e.timestamp) + " " + e.node_id;
    }
    return "ERR_BAD_COMMAND";
  }
};

class CoordinatorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    tmp = std::make_unique<TempDir>();
    cfg.node_id = "A";
    cfg.listen_host = "127.0.0.1";
    cfg.listen_port = 7101;
    cfg.num_replicas = 3;
    cfg.write_quorum = 2;
    cfg.read_quorum = 2;
    cfg.vnodes = 32;
    cfg.request_timeout_ms = 200;
    cfg.nodes = {
        {"A", "127.0.0.1", 7101},
        {"B", "127.0.0.1", 7102},
        {"C", "127.0.0.1", 7103},
    };
    StorageOptions sopts;
    sopts.data_dir = tmp->path + "/A";
    sopts.snapshot_wal_bytes = 1ULL << 30;
    storage = std::make_unique<Storage>(sopts);
    transport = std::make_shared<MockTransport>();
    transport->nodes["B"];
    transport->nodes["C"];
    coord = std::make_unique<Coordinator>(cfg, storage.get(), nullptr, transport);
  }

  bool wait_until(const std::function<bool()>& pred, int timeout_ms = 1000) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
      if (pred()) return true;
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return pred();
  }

  std::unique_ptr<TempDir> tmp;
  Config cfg;
  std::unique_ptr<Storage> storage;
  std::shared_ptr<MockTransport> transport;
  std::unique_ptr<Coordinator> coord;
};

}  // namespace

TEST_F(CoordinatorTest, QuorumWriteAndReadWithOneReplicaDown) {
  transport->set_mode("C", MockTransport::Fail);
  std::string resp = coord->put("user:42", "alice");
  ASSERT_EQ(resp.rfind("OK ", 0), 0) << resp;

  EXPECT_EQ(*storage->get("user:42"), "alice");
  ASSERT_TRUE(wait_until([&] {
    auto e = transport->peek("B", "user:42");
    return e.has_value() && e->value == "alice";
  }));
  EXPECT_FALSE(transport->peek("C", "user:42").has_value());

  std::string got = coord->get("user:42");
  EXPECT_EQ(got.rfind("VALUE alice ", 0), 0) << got;
  EXPECT_EQ(coord->get("nope"), "NOT_FOUND");
}

TEST_F(CoordinatorTest, BelowWriteQuorumReturnsError) {
  transport->set_mode("B", MockTransport::Fail);
  transport->set_mode("C", MockTransport::Fail);
  EXPECT_EQ(coord->put("k", "v"), "ERR_QUORUM");
  EXPECT_EQ(coord->del("k"), "ERR_QUORUM");
  // A failed write may have landed on the local replica only, but it is not
  // readable because a read quorum cannot be reached either.
  EXPECT_EQ(coord->get("k"), "ERR_QUORUM");
}

TEST_F(CoordinatorTest, BelowReadQuorumReturnsError) {
  // Write with C down: A and B hold the value.
  transport->set_mode("C", MockTransport::Fail);
  ASSERT_EQ(coord->put("k", "v").rfind("OK ", 0), 0);
  // Now B goes down too: only A is reachable, R=2 cannot be met.
  transport->set_mode("B", MockTransport::Fail);
  EXPECT_EQ(coord->get("k"), "ERR_QUORUM");
}

TEST_F(CoordinatorTest, TimeoutsMapToErrTimeoutAndOneSlowReplicaTolerated) {
  // Both remote replicas time out -> only local ack, no error-from-replica.
  transport->set_mode("B", MockTransport::Timeout);
  transport->set_mode("C", MockTransport::Timeout);
  // Use a short timeout so the test is fast.
  cfg.request_timeout_ms = 30;
  Coordinator c2(cfg, storage.get(), nullptr, transport);
  EXPECT_EQ(c2.put("k", "v"), "ERR_TIMEOUT");
  EXPECT_EQ(c2.get("k"), "ERR_TIMEOUT");

  // One timeout + one success + local = quorum met.
  transport->set_mode("B", MockTransport::Normal);
  EXPECT_EQ(c2.put("k", "v").rfind("OK ", 0), 0);
  EXPECT_EQ(c2.get("k").rfind("VALUE v ", 0), 0);
}

TEST_F(CoordinatorTest, ReadRepairFixesStaleAndMissingReplicas) {
  ASSERT_EQ(coord->put("k", "v1").rfind("OK ", 0), 0);
  auto written = *storage->get_raw("k");
  ASSERT_TRUE(wait_until([&] {
    auto b = transport->peek("B", "k");
    auto c = transport->peek("C", "k");
    return b.has_value() && c.has_value() && b->value == "v1" && c->value == "v1";
  }));

  // Make B stale (older value) and erase the key on C (missed the write).
  transport->poke("B", "k", Entry{"stale", written.timestamp - 5, "B", false});
  transport->poke("C", "k", Entry{"", 0, "", false});
  {
    std::lock_guard<std::mutex> lk(transport->mu);
    transport->nodes["C"].data.erase("k");
  }

  uint64_t repairs_before = coord->read_repairs();
  std::string got = coord->get("k");
  EXPECT_EQ(got.rfind("VALUE v1 ", 0), 0) << got;

  // One stale replica is repaired synchronously; a reply that arrives after
  // the read quorum is repaired in the background. Wait for convergence.
  ASSERT_TRUE(wait_until([&] {
    auto b = transport->peek("B", "k");
    auto c = transport->peek("C", "k");
    return b.has_value() && c.has_value() && b->value == "v1" && c->value == "v1" &&
           coord->read_repairs() >= repairs_before + 2;
  }))
      << "B value=" << (transport->peek("B", "k") ? transport->peek("B", "k")->value : "none")
      << " C value=" << (transport->peek("C", "k") ? transport->peek("C", "k")->value : "none")
      << " repairs=" << (coord->read_repairs() - repairs_before);

  auto b = transport->peek("B", "k");
  auto c = transport->peek("C", "k");
  ASSERT_TRUE(b.has_value());
  ASSERT_TRUE(c.has_value());
  EXPECT_EQ(b->value, "v1");
  EXPECT_EQ(c->value, "v1");
  EXPECT_EQ(b->timestamp, written.timestamp);
  EXPECT_EQ(c->timestamp, written.timestamp);
  EXPECT_EQ(b->node_id, "A");
  EXPECT_EQ(c->node_id, "A");
}

TEST_F(CoordinatorTest, ReadRepairAlsoRepairsLocalReplica) {
  // Simulate divergence where local A is stale and B/C hold the newest value.
  Entry newest{"fresh", 5000, "B", false};
  transport->poke("B", "k", newest);
  transport->poke("C", "k", newest);
  auto resp = coord->get("k");
  EXPECT_EQ(resp, "VALUE fresh 5000 B");
  ASSERT_TRUE(storage->get_raw("k").has_value());
  EXPECT_EQ(storage->get_raw("k")->value, "fresh");
  EXPECT_EQ(storage->get_raw("k")->timestamp, 5000u);
  EXPECT_EQ(storage->get_raw("k")->node_id, "B");
}

TEST_F(CoordinatorTest, DeleteWritesTombstoneAndRepairsOldValue) {
  ASSERT_EQ(coord->put("k", "v").rfind("OK ", 0), 0);
  auto put_entry = *storage->get_raw("k");
  ASSERT_TRUE(wait_until([&] {
    auto b = transport->peek("B", "k");
    auto c = transport->peek("C", "k");
    return b.has_value() && c.has_value();
  }));

  EXPECT_EQ(coord->del("k"), "OK");
  EXPECT_TRUE(storage->get_raw("k")->tombstone);
  EXPECT_EQ(storage->live_keys(), 0u);

  // R=3 collects all replies before returning, so no background read-repair
  // thread from an earlier read can race with the stale poke below.
  cfg.read_quorum = 3;
  Coordinator c3(cfg, storage.get(), nullptr, transport);
  EXPECT_EQ(c3.get("k"), "NOT_FOUND");

  // Resurrect an old value on B (as if B was down during the delete).
  transport->poke("B", "k", put_entry);
  uint64_t repairs_before = c3.read_repairs();
  EXPECT_EQ(c3.get("k"), "NOT_FOUND");  // read repair pushes the tombstone
  EXPECT_GE(c3.read_repairs(), repairs_before + 1);
  auto b = transport->peek("B", "k");
  ASSERT_TRUE(b.has_value());
  EXPECT_TRUE(b->tombstone);

  // A stale put can never resurrect the key on any replica.
  std::string stale_req = "REPLICA_PUT k old " + std::to_string(put_entry.timestamp) + " B";
  bool ok = false, to = false;
  transport->send(NodeInfo{"B", "127.0.0.1", 7102}, stale_req, 100, ok, to);
  auto b2 = transport->peek("B", "k");
  ASSERT_TRUE(b2.has_value());
  EXPECT_TRUE(b2->tombstone);
}

TEST_F(CoordinatorTest, LastWriteWinsTieBrokenByNodeId) {
  // R=3 forces the coordinator to collect all three replies before choosing.
  cfg.read_quorum = 3;
  Coordinator c3(cfg, storage.get(), nullptr, transport);
  transport->poke("B", "k", Entry{"from-b", 700, "B", false});
  transport->poke("C", "k", Entry{"from-c", 700, "C", false});
  auto resp = c3.get("k");
  EXPECT_EQ(resp, "VALUE from-c 700 C");

  // Higher timestamp beats higher node id.
  transport->poke("B", "k", Entry{"from-b-newer", 701, "B", false});
  auto resp2 = c3.get("k");
  EXPECT_EQ(resp2, "VALUE from-b-newer 701 B");
}

TEST_F(CoordinatorTest, DownNodesAreSkippedUsingFailureDetector) {
  bool c_reachable = false;
  FailureDetector fd({{"B", "127.0.0.1", 7102}, {"C", "127.0.0.1", 7103}}, 1000, 3,
                     [&](const NodeInfo& n) { return n.id == "B" || c_reachable; });
  for (int i = 0; i < 3; i++) fd.ping_once();
  EXPECT_TRUE(fd.is_up("B"));
  EXPECT_FALSE(fd.is_up("C"));

  Coordinator with_fd(cfg, storage.get(), &fd, transport);
  transport->reset_calls();
  EXPECT_EQ(with_fd.put("k", "v").rfind("OK ", 0), 0);
  EXPECT_EQ(with_fd.get("k").rfind("VALUE v ", 0), 0);
  EXPECT_EQ(transport->calls("B"), 2);
  EXPECT_EQ(transport->calls("C"), 0);  // down node never contacted

  // One more down (C is already down) -> only A is live -> ERR_QUORUM.
  FailureDetector fd2({{"B", "127.0.0.1", 7102}, {"C", "127.0.0.1", 7103}}, 1000, 3,
                      [](const NodeInfo&) { return false; });
  for (int i = 0; i < 3; i++) fd2.ping_once();
  Coordinator only_local(cfg, storage.get(), &fd2, transport);
  EXPECT_EQ(only_local.put("k2", "v2"), "ERR_QUORUM");
  EXPECT_EQ(only_local.get("k2"), "ERR_QUORUM");

  // C comes back: after one good round it is contacted again.
  c_reachable = true;
  fd.ping_once();
  EXPECT_TRUE(fd.is_up("C"));
  transport->reset_calls();
  EXPECT_EQ(with_fd.put("k3", "v3").rfind("OK ", 0), 0);
  EXPECT_TRUE(wait_until([&] { return transport->calls("C") == 1; }));
}

TEST_F(CoordinatorTest, ConfigurableQuorumsW1R1AndW3) {
  cfg.write_quorum = 1;
  cfg.read_quorum = 1;
  transport->set_mode("B", MockTransport::Fail);
  transport->set_mode("C", MockTransport::Fail);
  Coordinator w1(cfg, storage.get(), nullptr, transport);
  EXPECT_EQ(w1.put("k", "only-local").rfind("OK ", 0), 0);
  EXPECT_EQ(w1.get("k").rfind("VALUE only-local ", 0), 0);

  cfg.write_quorum = 3;
  cfg.read_quorum = 3;
  Coordinator w3(cfg, storage.get(), nullptr, transport);
  transport->set_mode("B", MockTransport::Normal);
  transport->set_mode("C", MockTransport::Fail);
  EXPECT_EQ(w3.put("k", "x"), "ERR_QUORUM");
}

TEST_F(CoordinatorTest, ValuesWithSpacesAndDeleteRoundTrip) {
  ASSERT_EQ(coord->put("note", "hello brave new world").rfind("OK ", 0), 0);
  auto got = coord->get("note");
  EXPECT_EQ(got.rfind("VALUE hello brave new world ", 0), 0) << got;
  EXPECT_EQ(coord->del("note"), "OK");
  EXPECT_EQ(coord->get("note"), "NOT_FOUND");
}

TEST_F(CoordinatorTest, TimestampsAreMonotonic) {
  uint64_t t1 = coord->next_timestamp();
  uint64_t t2 = coord->next_timestamp();
  uint64_t t3 = coord->next_timestamp();
  EXPECT_LT(t1, t2);
  EXPECT_LT(t2, t3);
}

TEST_F(CoordinatorTest, StatusAndBadCommands) {
  ASSERT_EQ(coord->put("a", "1").rfind("OK ", 0), 0);
  std::string st = coord->status();
  EXPECT_NE(st.find("node=A"), std::string::npos) << st;
  EXPECT_NE(st.find("keys=1"), std::string::npos) << st;
  EXPECT_NE(st.find("peers=B:up,C:up"), std::string::npos) << st;

  EXPECT_EQ(coord->handle_line(""), "ERR_BAD_COMMAND");
  EXPECT_EQ(coord->handle_line("FOO bar"), "ERR_BAD_COMMAND");
  EXPECT_EQ(coord->handle_line("PUT onlykey"), "ERR_BAD_COMMAND");
  EXPECT_EQ(coord->handle_line("GET"), "ERR_BAD_COMMAND");
  EXPECT_EQ(coord->handle_line("DELETE"), "ERR_BAD_COMMAND");
  // Keys cannot contain whitespace (values may contain spaces, see above).
  EXPECT_EQ(coord->handle_line(std::string("PUT bad\tkey value")), "ERR_BAD_COMMAND");
}
