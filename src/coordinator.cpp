#include "coordinator.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>

#include "failure_detector.h"
#include "protocol.h"

namespace {

uint64_t wall_now_ms() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

bool parse_u64(const std::string& s, uint64_t& out) {
  if (s.empty()) return false;
  try {
    size_t idx = 0;
    unsigned long long v = std::stoull(s, &idx);
    if (idx != s.size()) return false;
    out = v;
    return true;
  } catch (...) {
    return false;
  }
}

std::string first_token(const std::string& line) {
  size_t sp = line.find(' ');
  return sp == std::string::npos ? line : line.substr(0, sp);
}

}  // namespace

std::string TcpReplicaTransport::send(const NodeInfo& node, const std::string& request,
                                      int timeout_ms, bool& ok, bool& timed_out) {
  IoResult r = tcp_request(node.host, node.port, request, timeout_ms);
  ok = r.ok;
  timed_out = r.timed_out;
  return r.line;
}

std::string format_replica_get(const Storage& storage, const std::string& key) {
  auto e = storage.get_raw(key);
  if (!e) return "NOT_FOUND";
  if (e->tombstone) {
    return "TOMBSTONE " + std::to_string(e->timestamp) + " " + e->node_id;
  }
  return "VALUE " + e->value + " " + std::to_string(e->timestamp) + " " + e->node_id;
}

ReplicaRead parse_replica_get(const std::string& line) {
  ReplicaRead r;
  if (line == "NOT_FOUND") {
    r.kind = ReplicaRead::NotFound;
    return r;
  }
  if (line.rfind("VALUE ", 0) == 0) {
    std::string s = line.substr(6);
    // Format: <value> <timestamp> <node_id>, parsed from the right so that
    // values may contain spaces (or be empty).
    size_t last = s.rfind(' ');
    if (last == std::string::npos) return r;
    size_t prev = last == 0 ? std::string::npos : s.rfind(' ', last - 1);
    if (prev == std::string::npos) return r;
    uint64_t ts = 0;
    if (!parse_u64(s.substr(prev + 1, last - prev - 1), ts)) return r;
    r.kind = ReplicaRead::Value;
    r.entry.value = s.substr(0, prev);
    r.entry.timestamp = ts;
    r.entry.node_id = s.substr(last + 1);
    r.entry.tombstone = false;
    return r;
  }
  if (line.rfind("TOMBSTONE ", 0) == 0) {
    std::string s = line.substr(10);
    size_t sp = s.find(' ');
    if (sp == std::string::npos) return r;
    uint64_t ts = 0;
    if (!parse_u64(s.substr(0, sp), ts)) return r;
    r.kind = ReplicaRead::Tombstone;
    r.entry.timestamp = ts;
    r.entry.node_id = s.substr(sp + 1);
    r.entry.tombstone = true;
    return r;
  }
  return r;  // Invalid
}

bool parse_replica_write(const std::string& rest, std::string& key, std::string& value,
                         uint64_t& ts, std::string& node_id) {
  // rest = "key value... <ts> <node_id>"
  size_t key_end = rest.find(' ');
  if (key_end == std::string::npos || key_end == 0) return false;
  key = rest.substr(0, key_end);
  std::string tail = rest.substr(key_end + 1);  // "value... ts node_id"
  size_t last = tail.rfind(' ');
  if (last == std::string::npos || last == 0) return false;
  size_t prev = tail.rfind(' ', last - 1);
  if (prev == std::string::npos) return false;
  std::string ts_str = tail.substr(prev + 1, last - prev - 1);
  if (!parse_u64(ts_str, ts)) return false;
  node_id = tail.substr(last + 1);
  if (node_id.empty()) return false;
  value = tail.substr(0, prev);
  return true;
}

bool parse_replica_delete(const std::string& rest, std::string& key, uint64_t& ts,
                          std::string& node_id) {
  // rest = "key <ts> <node_id>"
  size_t sp = rest.find(' ');
  if (sp == std::string::npos || sp == 0) return false;
  key = rest.substr(0, sp);
  std::string tail = rest.substr(sp + 1);
  size_t sp2 = tail.rfind(' ');
  if (sp2 == std::string::npos || sp2 == 0) return false;
  if (!parse_u64(tail.substr(0, sp2), ts)) return false;
  node_id = tail.substr(sp2 + 1);
  return !node_id.empty();
}

bool repair_replica(const Config& cfg, Storage* storage, ReplicaTransport* transport,
                    const std::string& node_id, const std::string& key, const Entry& e,
                    int timeout_ms) {
  if (node_id == cfg.node_id) {
    return storage->apply(key, e);  // stale local replica is repaired in place
  }
  const NodeInfo* info = cfg.find(node_id);
  if (!info) return false;
  std::string request;
  if (e.tombstone) {
    request = "REPLICA_DELETE " + key + " " + std::to_string(e.timestamp) + " " + e.node_id;
  } else {
    request = "REPLICA_PUT " + key + " " + e.value + " " + std::to_string(e.timestamp) + " " +
              e.node_id;
  }
  bool ok = false, timed_out = false;
  std::string resp = transport->send(*info, request, timeout_ms, ok, timed_out);
  return ok && resp.rfind("OK", 0) == 0;
}

Coordinator::Coordinator(const Config& cfg, Storage* storage, const FailureDetector* fd,
                         std::shared_ptr<ReplicaTransport> transport)
    : cfg_(cfg),
      storage_(storage),
      fd_(fd),
      transport_(std::move(transport)),
      ring_(cfg.nodes, cfg.vnodes) {}

uint64_t Coordinator::next_timestamp() {
  // Never go below a timestamp already seen on this replica, even if this
  // coordinator's monotonic bump ran ahead of the wall clock. Otherwise a
  // delete from a different node could get an older timestamp and lose LWW
  // to an existing value.
  uint64_t base = std::max(wall_now_ms(), storage_->max_timestamp());
  uint64_t prev = last_ts_.load();
  for (;;) {
    uint64_t next = std::max(base, prev + 1);
    if (last_ts_.compare_exchange_weak(prev, next)) return next;
  }
}

std::vector<std::string> Coordinator::live_replicas(const std::string& key) const {
  auto pref = ring_.preference_list_for_key(key, cfg_.num_replicas);
  std::vector<std::string> live;
  for (const auto& id : pref) {
    if (id == cfg_.node_id || !fd_ || fd_->is_up(id)) live.push_back(id);
  }
  return live;
}

std::string Coordinator::local_replica_command(const std::string& request) {
  std::string cmd = first_token(request);
  std::string rest = request.size() > cmd.size() ? request.substr(cmd.size() + 1) : std::string();
  if (cmd == "REPLICA_PUT" || cmd == "REPLICA_DELETE") {
    std::string key, value, node_id;
    uint64_t ts = 0;
    bool is_delete = (cmd == "REPLICA_DELETE");
    bool parsed = is_delete ? parse_replica_delete(rest, key, ts, node_id)
                            : parse_replica_write(rest, key, value, ts, node_id);
    if (!parsed) return "ERR_BAD_COMMAND";
    Entry e;
    e.timestamp = ts;
    e.node_id = node_id;
    e.tombstone = is_delete;
    e.value = is_delete ? std::string() : value;
    storage_->apply(key, e);
    replica_puts_.fetch_add(1);
    return "OK " + std::to_string(ts);
  }
  if (cmd == "REPLICA_GET") {
    return format_replica_get(*storage_, rest);
  }
  return "ERR_BAD_COMMAND";
}

std::shared_ptr<Coordinator::FanoutState> Coordinator::fanout(
    const std::vector<std::string>& replicas, const std::string& request, size_t needed,
    bool count_ok_prefix_only, int timeout_ms) {
  auto state = std::make_shared<FanoutState>();
  state->replies.resize(replicas.size());

  auto is_good = [count_ok_prefix_only](const std::string& line) {
    if (count_ok_prefix_only) return line.rfind("OK", 0) == 0;
    return parse_replica_get(line).kind != ReplicaRead::Invalid;
  };

  for (size_t i = 0; i < replicas.size(); i++) {
    const std::string id = replicas[i];
    auto finish = [state, i, id, is_good](const std::string& line, bool ok, bool timed_out) {
      {
        std::lock_guard<std::mutex> lk(state->mu);
        state->replies[i].node = id;
        state->replies[i].line = line;
        state->replies[i].ok = ok;
        state->replies[i].timed_out = timed_out;
        state->replies[i].good = ok && is_good(line);
        state->done++;
        if (state->replies[i].good) state->good++;
      }
      state->cv.notify_all();
    };

    if (id == cfg_.node_id) {
      // Local replica: execute inline (no network).
      std::string line;
      try {
        line = local_replica_command(request);
        finish(line, true, false);
      } catch (const std::exception&) {
        finish("ERR_INTERNAL", false, false);
      }
    } else {
      const NodeInfo* info = cfg_.find(id);
      if (!info) {
        finish("ERR_UNKNOWN_NODE", false, false);
        continue;
      }
      NodeInfo node = *info;
      auto transport = transport_;
      // Detached threads: a slow replica never blocks the client after the
      // quorum is met. Shared state keeps late replies safe.
      std::thread([state, finish, node, request, transport, timeout_ms]() {
        bool ok = false, timed_out = false;
        std::string line;
        try {
          line = transport->send(node, request, timeout_ms, ok, timed_out);
        } catch (...) {
          ok = false;
        }
        finish(line, ok, timed_out);
      }).detach();
    }
  }

  {
    std::unique_lock<std::mutex> lk(state->mu);
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    state->cv.wait_until(lk, deadline, [&] {
      return state->good >= needed || state->done == replicas.size();
    });
  }
  return state;
}

std::string Coordinator::put(const std::string& key, const std::string& value) {
  std::string bad = "ERR_BAD_COMMAND";
  if (key.empty() || key.find(' ') != std::string::npos || key.find('\t') != std::string::npos) {
    return bad;
  }
  if (value.find('\n') != std::string::npos || value.find('\r') != std::string::npos) {
    return bad;
  }

  auto replicas = live_replicas(key);
  if (static_cast<int>(replicas.size()) < cfg_.write_quorum) return "ERR_QUORUM";

  uint64_t ts = next_timestamp();
  std::string request =
      "REPLICA_PUT " + key + " " + value + " " + std::to_string(ts) + " " + cfg_.node_id;

  auto state = fanout(replicas, request, static_cast<size_t>(cfg_.write_quorum), true,
                      cfg_.request_timeout_ms);
  int acks = 0;
  bool any_timeout = false;
  {
    std::lock_guard<std::mutex> lk(state->mu);
    for (const auto& r : state->replies) {
      if (r.good) acks++;
      if (!r.ok && r.timed_out) any_timeout = true;
    }
  }
  if (acks >= cfg_.write_quorum) return "OK " + std::to_string(ts);
  if (any_timeout) return "ERR_TIMEOUT";
  return "ERR_QUORUM";
}

std::string Coordinator::get(const std::string& key) {
  if (key.empty() || key.find(' ') != std::string::npos || key.find('\t') != std::string::npos) {
    return "ERR_BAD_COMMAND";
  }

  auto replicas = live_replicas(key);
  if (static_cast<int>(replicas.size()) < cfg_.read_quorum) return "ERR_QUORUM";

  auto state = fanout(replicas, "REPLICA_GET " + key, static_cast<size_t>(cfg_.read_quorum),
                      false, cfg_.request_timeout_ms);

  std::vector<FanoutReply> snapshot;
  {
    std::lock_guard<std::mutex> lk(state->mu);
    snapshot = state->replies;
  }

  int responses = 0;
  bool any_timeout = false;
  std::optional<Entry> newest;
  std::vector<bool> handled(replicas.size(), false);

  for (size_t i = 0; i < snapshot.size(); i++) {
    const auto& r = snapshot[i];
    if (!r.ok) {
      if (r.timed_out) any_timeout = true;
      continue;
    }
    ReplicaRead rr = parse_replica_get(r.line);
    if (rr.kind == ReplicaRead::Invalid) continue;
    responses++;
    handled[i] = true;
    if (rr.kind == ReplicaRead::Value || rr.kind == ReplicaRead::Tombstone) {
      if (!newest || version_newer(rr.entry, *newest)) newest = rr.entry;
    }
  }

  if (responses < cfg_.read_quorum) {
    if (any_timeout) return "ERR_TIMEOUT";
    return "ERR_QUORUM";
  }

  if (newest) {
    const Entry newest_copy = *newest;
    auto is_stale = [&newest_copy](const ReplicaRead& rr) {
      if (rr.kind == ReplicaRead::NotFound) return !newest_copy.tombstone;
      if (rr.kind == ReplicaRead::Invalid) return false;
      return !version_equal(rr.entry, newest_copy) && version_newer(newest_copy, rr.entry);
    };

    // Synchronous repair of replicas whose replies we already have.
    for (size_t i = 0; i < snapshot.size(); i++) {
      if (!handled[i] || !snapshot[i].ok) continue;
      ReplicaRead rr = parse_replica_get(snapshot[i].line);
      if (is_stale(rr)) {
        if (repair_replica(cfg_, storage_, transport_.get(), replicas[i], key, newest_copy,
                           cfg_.request_timeout_ms)) {
          read_repairs_->fetch_add(1);
        }
      }
    }

    // Slow replicas that reply after the read quorum: repair them without
    // delaying the client. If every reply has already arrived by the time we
    // check, repair the late ones inline now (there is nothing to wait for).
    auto is_stale_line = [newest_copy](const std::string& line) {
      ReplicaRead rr = parse_replica_get(line);
      if (rr.kind == ReplicaRead::NotFound) return !newest_copy.tombstone;
      if (rr.kind == ReplicaRead::Invalid) return false;
      return !version_equal(rr.entry, newest_copy) && version_newer(newest_copy, rr.entry);
    };
    std::vector<FanoutReply> late_now;
    bool all_done = false;
    {
      std::lock_guard<std::mutex> lk(state->mu);
      all_done = (state->done == replicas.size());
      if (all_done) {
        for (size_t i = 0; i < replicas.size(); i++) {
          if (!handled[i] && state->replies[i].ok) late_now.push_back(state->replies[i]);
        }
      }
    }
    for (const auto& r : late_now) {
      if (r.node == cfg_.node_id) continue;
      if (is_stale_line(r.line) &&
          repair_replica(cfg_, storage_, transport_.get(), r.node, key, newest_copy,
                         cfg_.request_timeout_ms)) {
        read_repairs_->fetch_add(1);
      }
    }
    if (!all_done) {
      Config cfg_copy = cfg_;
      auto transport = transport_;
      auto repairs = read_repairs_;
      int timeout = cfg_.request_timeout_ms;
      // Only remote replicas can be "late": the local replica always answers
      // inline before the quorum wait starts. The thread never touches the
      // coordinator or storage pointers, only copied state and shared_ptrs.
      std::thread([state, handled, replicas, key, newest_copy, cfg_copy, transport, repairs,
                   timeout, is_stale_line]() {
        {
          std::unique_lock<std::mutex> lk(state->mu);
          auto deadline =
              std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout);
          state->cv.wait_until(lk, deadline,
                               [&] { return state->done == replicas.size(); });
        }
        std::vector<FanoutReply> late;
        {
          std::lock_guard<std::mutex> lk(state->mu);
          for (size_t i = 0; i < replicas.size(); i++) {
            if (!handled[i] && state->replies[i].ok) late.push_back(state->replies[i]);
          }
        }
        for (const auto& r : late) {
          if (r.node == cfg_copy.node_id) continue;
          if (is_stale_line(r.line) && repair_replica(cfg_copy, nullptr, transport.get(), r.node,
                                                      key, newest_copy, timeout)) {
            repairs->fetch_add(1);
          }
        }
      }).detach();
    }
  }

  if (!newest || newest->tombstone) return "NOT_FOUND";
  return "VALUE " + newest->value + " " + std::to_string(newest->timestamp) + " " +
         newest->node_id;
}

std::string Coordinator::del(const std::string& key) {
  if (key.empty() || key.find(' ') != std::string::npos || key.find('\t') != std::string::npos) {
    return "ERR_BAD_COMMAND";
  }
  auto replicas = live_replicas(key);
  if (static_cast<int>(replicas.size()) < cfg_.write_quorum) return "ERR_QUORUM";

  uint64_t ts = next_timestamp();
  std::string request =
      "REPLICA_DELETE " + key + " " + std::to_string(ts) + " " + cfg_.node_id;
  auto state = fanout(replicas, request, static_cast<size_t>(cfg_.write_quorum), true,
                      cfg_.request_timeout_ms);
  int acks = 0;
  bool any_timeout = false;
  {
    std::lock_guard<std::mutex> lk(state->mu);
    for (const auto& r : state->replies) {
      if (r.good) acks++;
      if (!r.ok && r.timed_out) any_timeout = true;
    }
  }
  if (acks >= cfg_.write_quorum) return "OK";
  if (any_timeout) return "ERR_TIMEOUT";
  return "ERR_QUORUM";
}

std::string Coordinator::status() {
  std::string out = "STATUS node=" + cfg_.node_id +
                    " keys=" + std::to_string(storage_->live_keys()) + " peers=";
  bool first = true;
  for (const auto& n : cfg_.nodes) {
    if (n.id == cfg_.node_id) continue;
    bool up = fd_ ? fd_->is_up(n.id) : true;
    if (!first) out += ",";
    out += n.id + ":" + (up ? "up" : "down");
    first = false;
  }
  if (first) out += "-";
  return out;
}

std::string Coordinator::handle_line(const std::string& raw_line) {
  std::string line = trim_copy(raw_line);
  if (line.empty()) return "ERR_BAD_COMMAND";
  std::string cmd = first_token(line);
  std::string rest = line.size() > cmd.size() ? line.substr(cmd.size() + 1) : std::string();

  try {
    if (cmd == "PUT") {
      // PUT key value...  (value is the rest of the line, may contain spaces)
      size_t sp = rest.find(' ');
      if (sp == std::string::npos) return "ERR_BAD_COMMAND";
      std::string key = rest.substr(0, sp);
      std::string value = rest.substr(sp + 1);
      return put(key, value);
    }
    if (cmd == "GET") {
      return get(trim_copy(rest));
    }
    if (cmd == "DELETE") {
      return del(trim_copy(rest));
    }
    if (cmd == "STATUS") {
      return status();
    }
  } catch (const std::exception&) {
    return "ERR_INTERNAL";
  }
  return "ERR_BAD_COMMAND";
}
