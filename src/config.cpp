#include "config.h"

#include <fstream>
#include <sstream>
#include <stdexcept>

namespace {

std::string strip_comment(const std::string& line) {
  auto pos = line.find('#');
  return pos == std::string::npos ? line : line.substr(0, pos);
}

int to_int(const std::string& s, const std::string& key) {
  try {
    size_t idx = 0;
    int v = std::stoi(s, &idx);
    if (idx != s.size()) throw std::invalid_argument("trailing");
    return v;
  } catch (const std::exception&) {
    throw std::runtime_error("Config: invalid integer for '" + key + "': " + s);
  }
}

uint64_t to_u64(const std::string& s, const std::string& key) {
  try {
    size_t idx = 0;
    unsigned long long v = std::stoull(s, &idx);
    if (idx != s.size()) throw std::invalid_argument("trailing");
    return static_cast<uint64_t>(v);
  } catch (const std::exception&) {
    throw std::runtime_error("Config: invalid number for '" + key + "': " + s);
  }
}

}  // namespace

Config Config::load(const std::string& path) {
  std::ifstream in(path);
  if (!in) {
    throw std::runtime_error("Config: cannot open file: " + path);
  }

  Config cfg;
  std::string raw;
  int lineno = 0;
  while (std::getline(in, raw)) {
    lineno++;
    std::string line = strip_comment(raw);
    std::istringstream iss(line);
    std::vector<std::string> tok;
    std::string t;
    while (iss >> t) tok.push_back(t);
    if (tok.empty()) continue;

    auto need = [&](size_t n) {
      if (tok.size() != n) {
        throw std::runtime_error("Config line " + std::to_string(lineno) +
                                 ": expected " + std::to_string(n - 1) +
                                 " value(s) for '" + tok[0] + "'");
      }
    };

    const std::string& k = tok[0];
    if (k == "node_id") {
      need(2);
      cfg.node_id = tok[1];
    } else if (k == "listen_host") {
      need(2);
      cfg.listen_host = tok[1];
    } else if (k == "listen_port") {
      need(2);
      cfg.listen_port = to_int(tok[1], k);
    } else if (k == "data_dir") {
      need(2);
      cfg.data_dir = tok[1];
    } else if (k == "num_replicas") {
      need(2);
      cfg.num_replicas = to_int(tok[1], k);
    } else if (k == "write_quorum") {
      need(2);
      cfg.write_quorum = to_int(tok[1], k);
    } else if (k == "read_quorum") {
      need(2);
      cfg.read_quorum = to_int(tok[1], k);
    } else if (k == "vnodes") {
      need(2);
      cfg.vnodes = to_int(tok[1], k);
    } else if (k == "ping_interval_ms") {
      need(2);
      cfg.ping_interval_ms = to_int(tok[1], k);
    } else if (k == "ping_failures") {
      need(2);
      cfg.ping_failures = to_int(tok[1], k);
    } else if (k == "request_timeout_ms") {
      need(2);
      cfg.request_timeout_ms = to_int(tok[1], k);
    } else if (k == "fsync_policy") {
      need(2);
      cfg.fsync_policy = tok[1];
      if (cfg.fsync_policy != "each" && cfg.fsync_policy != "interval") {
        throw std::runtime_error("Config: fsync_policy must be 'each' or 'interval'");
      }
    } else if (k == "fsync_interval_ms") {
      need(2);
      cfg.fsync_interval_ms = to_int(tok[1], k);
    } else if (k == "snapshot_wal_bytes") {
      need(2);
      cfg.snapshot_wal_bytes = to_u64(tok[1], k);
    } else if (k == "tombstone_retention_ms") {
      need(2);
      cfg.tombstone_retention_ms = to_u64(tok[1], k);
    } else if (k == "threads") {
      need(2);
      cfg.threads = to_int(tok[1], k);
    } else if (k == "fault_drop_percent") {
      need(2);
      cfg.fault_drop_percent = to_int(tok[1], k);
    } else if (k == "fault_delay_percent") {
      need(2);
      cfg.fault_delay_percent = to_int(tok[1], k);
    } else if (k == "fault_delay_ms") {
      need(2);
      cfg.fault_delay_ms = to_int(tok[1], k);
    } else if (k == "node") {
      need(4);
      NodeInfo n;
      n.id = tok[1];
      n.host = tok[2];
      n.port = to_int(tok[3], k);
      cfg.nodes.push_back(n);
    } else {
      throw std::runtime_error("Config line " + std::to_string(lineno) +
                               ": unknown key '" + k + "'");
    }
  }

  // Validation.
  if (cfg.node_id.empty()) throw std::runtime_error("Config: node_id is required");
  if (cfg.listen_port <= 0 || cfg.listen_port > 65535)
    throw std::runtime_error("Config: listen_port out of range");
  if (cfg.nodes.empty()) throw std::runtime_error("Config: at least one 'node' entry is required");
  if (cfg.num_replicas < 1) throw std::runtime_error("Config: num_replicas must be >= 1");
  if (cfg.write_quorum < 1 || cfg.write_quorum > cfg.num_replicas)
    throw std::runtime_error("Config: write_quorum must be in [1, num_replicas]");
  if (cfg.read_quorum < 1 || cfg.read_quorum > cfg.num_replicas)
    throw std::runtime_error("Config: read_quorum must be in [1, num_replicas]");
  if (static_cast<int>(cfg.nodes.size()) < cfg.num_replicas)
    throw std::runtime_error("Config: cluster has fewer nodes than num_replicas");
  if (cfg.vnodes < 1) throw std::runtime_error("Config: vnodes must be >= 1");
  if (cfg.threads < 1) throw std::runtime_error("Config: threads must be >= 1");
  if (cfg.request_timeout_ms < 1) throw std::runtime_error("Config: request_timeout_ms must be >= 1");

  bool found_self = false;
  for (const auto& n : cfg.nodes) {
    if (n.id == cfg.node_id) found_self = true;
  }
  if (!found_self) {
    throw std::runtime_error("Config: node_id '" + cfg.node_id + "' is not in the node list");
  }
  return cfg;
}

const NodeInfo& Config::self() const {
  for (const auto& n : nodes) {
    if (n.id == node_id) return n;
  }
  throw std::runtime_error("Config: self node not found");
}

const NodeInfo* Config::find(const std::string& id) const {
  for (const auto& n : nodes) {
    if (n.id == id) return &n;
  }
  return nullptr;
}
