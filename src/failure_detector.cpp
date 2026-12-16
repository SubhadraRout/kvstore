#include "failure_detector.h"

#include <chrono>

FailureDetector::FailureDetector(std::vector<NodeInfo> peers, int interval_ms, int failure_threshold,
                                 PingFn ping)
    : interval_ms_(interval_ms > 0 ? interval_ms : 1000),
      failure_threshold_(failure_threshold > 0 ? failure_threshold : 3),
      ping_(std::move(ping)) {
  for (auto& p : peers) {
    PeerState s;
    s.info = std::move(p);
    peers_.push_back(std::move(s));
  }
}

FailureDetector::~FailureDetector() { stop(); }

void FailureDetector::start() {
  bool expected = false;
  if (!started_.compare_exchange_strong(expected, true)) return;
  stop_.store(false);
  thread_ = std::thread([this] { loop(); });
}

void FailureDetector::stop() {
  stop_.store(true);
  if (thread_.joinable()) thread_.join();
  started_.store(false);
}

void FailureDetector::ping_once() {
  // Copy peer list under lock; do network I/O without holding the lock.
  std::vector<NodeInfo> infos;
  {
    std::lock_guard<std::mutex> lk(mu_);
    for (const auto& p : peers_) infos.push_back(p.info);
  }
  std::vector<bool> results;
  results.reserve(infos.size());
  for (const auto& info : infos) {
    bool ok = false;
    try {
      ok = ping_ && ping_(info);
    } catch (...) {
      ok = false;
    }
    results.push_back(ok);
  }
  std::lock_guard<std::mutex> lk(mu_);
  for (size_t i = 0; i < peers_.size(); i++) {
    auto& p = peers_[i];
    if (results[i]) {
      p.consecutive_failures = 0;
      p.up = true;
    } else {
      p.consecutive_failures++;
      if (p.consecutive_failures >= failure_threshold_) p.up = false;
    }
  }
}

bool FailureDetector::is_up(const std::string& node_id) const {
  std::lock_guard<std::mutex> lk(mu_);
  for (const auto& p : peers_) {
    if (p.info.id == node_id) return p.up;
  }
  return true;  // self or unknown
}

std::map<std::string, bool> FailureDetector::snapshot() const {
  std::lock_guard<std::mutex> lk(mu_);
  std::map<std::string, bool> out;
  for (const auto& p : peers_) out[p.info.id] = p.up;
  return out;
}

void FailureDetector::loop() {
  while (!stop_.load()) {
    ping_once();
    // Sleep in small slices so stop() returns quickly.
    int slept = 0;
    while (slept < interval_ms_ && !stop_.load()) {
      int chunk = std::min(50, interval_ms_ - slept);
      std::this_thread::sleep_for(std::chrono::milliseconds(chunk));
      slept += chunk;
    }
  }
}
