#pragma once
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "config.h"

class Storage;
class Coordinator;
class FailureDetector;

// Network layer: accepts TCP connections, parses newline-delimited commands,
// and runs a fixed-size worker thread pool. Handles client commands
// (PUT/GET/DELETE/STATUS) and internal commands (REPLICA_*, PING).
class NodeServer {
 public:
  NodeServer(const Config& cfg, Storage* storage, Coordinator* coordinator, FailureDetector* fd);
  ~NodeServer();
  NodeServer(const NodeServer&) = delete;
  NodeServer& operator=(const NodeServer&) = delete;

  // Binds and starts listening + worker threads. Returns false if bind fails.
  bool start();
  void stop();

  int bound_port() const { return bound_port_; }

  // Handles one command line and returns the response line (no newline).
  std::string handle_line(const std::string& line);

 private:
  std::string handle_internal(const std::string& cmd, const std::string& rest);
  void accept_loop();
  void worker_loop();
  void serve_connection(int fd);
  void enqueue(int fd);

  Config cfg_;
  Storage* storage_;
  Coordinator* coordinator_;
  FailureDetector* fd_;  // unused directly, kept for symmetry/future filters

  int listen_fd_ = -1;
  int bound_port_ = 0;
  std::atomic<bool> stop_{false};
  std::thread accept_thread_;
  std::vector<std::thread> workers_;
  std::mutex qmu_;
  std::condition_variable qcv_;
  std::deque<int> queue_;
  static constexpr size_t kMaxQueued = 4096;
};
