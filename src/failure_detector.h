#pragma once
#include <atomic>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "config.h"

// Heartbeat-based failure detector.
// Every peer is pinged once per interval. After `failure_threshold`
// consecutive failed pings it is marked down; a successful ping marks it up.
class FailureDetector {
 public:
  using PingFn = std::function<bool(const NodeInfo&)>;

  FailureDetector(std::vector<NodeInfo> peers, int interval_ms, int failure_threshold, PingFn ping);
  ~FailureDetector();
  FailureDetector(const FailureDetector&) = delete;
  FailureDetector& operator=(const FailureDetector&) = delete;

  void start();
  void stop();

  // Run one round of pings synchronously (used by the background thread and tests).
  void ping_once();

  // Unknown node ids are treated as up (we do not track ourselves).
  bool is_up(const std::string& node_id) const;

  // node id -> up/down for all tracked peers.
  std::map<std::string, bool> snapshot() const;

 private:
  struct PeerState {
    NodeInfo info;
    int consecutive_failures = 0;
    bool up = true;
  };

  void loop();

  mutable std::mutex mu_;
  std::vector<PeerState> peers_;
  int interval_ms_;
  int failure_threshold_;
  PingFn ping_;
  std::atomic<bool> stop_{false};
  std::atomic<bool> started_{false};
  std::thread thread_;
};
