#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "config.h"
#include "coordinator.h"
#include "failure_detector.h"
#include "node_server.h"
#include "protocol.h"
#include "storage.h"

namespace {
std::atomic<bool> g_stop{false};

void handle_signal(int) { g_stop.store(true); }

void usage(const char* prog) {
  std::cerr << "Usage: " << prog << " --config <path/to/node.conf>\n";
}
}  // namespace

int main(int argc, char** argv) {
  std::string config_path;
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    if ((a == "--config" || a == "-c") && i + 1 < argc) {
      config_path = argv[++i];
    } else if (a == "--help" || a == "-h") {
      usage(argv[0]);
      return 0;
    } else {
      std::cerr << "Unknown argument: " << a << "\n";
      usage(argv[0]);
      return 2;
    }
  }
  if (config_path.empty()) {
    usage(argv[0]);
    return 2;
  }

  std::signal(SIGPIPE, SIG_IGN);
  struct sigaction sa {};
  sa.sa_handler = handle_signal;
  sigemptyset(&sa.sa_mask);
  sigaction(SIGINT, &sa, nullptr);
  sigaction(SIGTERM, &sa, nullptr);

  Config cfg;
  try {
    cfg = Config::load(config_path);
  } catch (const std::exception& e) {
    std::cerr << "Failed to load config: " << e.what() << "\n";
    return 1;
  }

  StorageOptions sopts;
  sopts.data_dir = cfg.data_dir;
  sopts.fsync_policy = cfg.fsync_policy;
  sopts.fsync_interval_ms = cfg.fsync_interval_ms;
  sopts.snapshot_wal_bytes = cfg.snapshot_wal_bytes;
  sopts.tombstone_retention_ms = cfg.tombstone_retention_ms;

  std::unique_ptr<Storage> storage;
  try {
    storage = std::make_unique<Storage>(sopts);
  } catch (const std::exception& e) {
    std::cerr << "Failed to open storage: " << e.what() << "\n";
    return 1;
  }
  auto stats = storage->recovery_stats();
  std::cerr << "recovery: snapshot_entries=" << stats.snapshot_entries
            << " wal_records=" << stats.wal_records
            << " truncated_bytes=" << stats.truncated_bytes << "\n";

  // Peers = all configured nodes except self.
  std::vector<NodeInfo> peers;
  for (const auto& n : cfg.nodes) {
    if (n.id != cfg.node_id) peers.push_back(n);
  }

  int ping_timeout = std::min(cfg.request_timeout_ms, 300);
  FailureDetector fd(peers, cfg.ping_interval_ms, cfg.ping_failures, [ping_timeout](const NodeInfo& n) {
    IoResult r = tcp_request(n.host, n.port, "PING", ping_timeout);
    return r.ok && r.line.rfind("PONG", 0) == 0;
  });

  auto transport = std::make_shared<TcpReplicaTransport>();
  Coordinator coordinator(cfg, storage.get(), &fd, transport);
  NodeServer server(cfg, storage.get(), &coordinator, &fd);

  if (!server.start()) {
    std::cerr << "Failed to bind " << cfg.listen_host << ":" << cfg.listen_port << "\n";
    return 1;
  }
  fd.start();

  std::cout << "NODE " << cfg.node_id << " listening on " << cfg.listen_host << ":"
            << server.bound_port() << " data_dir=" << cfg.data_dir << " N=" << cfg.num_replicas
            << " W=" << cfg.write_quorum << " R=" << cfg.read_quorum
            << " fsync=" << cfg.fsync_policy << std::endl;

  while (!g_stop.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  fd.stop();
  server.stop();
  storage->flush();
  storage.reset();
  std::cerr << "node " << cfg.node_id << " stopped cleanly\n";
  return 0;
}
