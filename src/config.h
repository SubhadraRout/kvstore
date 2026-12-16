#pragma once
#include <cstdint>
#include <string>
#include <vector>

struct NodeInfo {
  std::string id;
  std::string host;
  int port = 0;
};

struct Config {
  std::string node_id;
  std::string listen_host = "0.0.0.0";
  int listen_port = 7000;
  std::string data_dir = "data";

  int num_replicas = 3;   // N
  int write_quorum = 2;   // W
  int read_quorum = 2;    // R
  int vnodes = 150;       // virtual nodes per physical node

  int ping_interval_ms = 1000;
  int ping_failures = 3;
  int request_timeout_ms = 500;

  std::string fsync_policy = "each";  // "each" or "interval"
  int fsync_interval_ms = 10;

  uint64_t snapshot_wal_bytes = 4ULL * 1024 * 1024;
  uint64_t tombstone_retention_ms = 600000;
  int threads = 16;

  // Fault injection for peer (REPLICA_*) messages only.
  int fault_drop_percent = 0;
  int fault_delay_percent = 0;
  int fault_delay_ms = 0;

  std::vector<NodeInfo> nodes;

  static Config load(const std::string& path);

  const NodeInfo& self() const;
  const NodeInfo* find(const std::string& id) const;
  bool is_self(const std::string& id) const { return id == node_id; }
};
