// Prints key distribution across nodes for the hash ring (used for E7 balance).
// Usage: ring_stats --config <node.conf> --keys 100000 [--vnodes N]
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <map>
#include <string>
#include <vector>

#include "config.h"
#include "hash_ring.h"

int main(int argc, char** argv) {
  std::string config_path;
  int keys = 100000;
  int vnodes_override = -1;
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    if (a == "--config" && i + 1 < argc) config_path = argv[++i];
    else if (a == "--keys" && i + 1 < argc) keys = std::atoi(argv[++i]);
    else if (a == "--vnodes" && i + 1 < argc) vnodes_override = std::atoi(argv[++i]);
    else {
      std::cerr << "Usage: ring_stats --config <conf> --keys N [--vnodes V]\n";
      return 2;
    }
  }
  if (config_path.empty() || keys <= 0) {
    std::cerr << "Usage: ring_stats --config <conf> --keys N [--vnodes V]\n";
    return 2;
  }

  Config cfg = Config::load(config_path);
  int vnodes = vnodes_override > 0 ? vnodes_override : cfg.vnodes;
  HashRing ring(cfg.nodes, vnodes);

  std::map<std::string, int> counts;
  for (const auto& n : cfg.nodes) counts[n.id] = 0;
  for (int i = 0; i < keys; i++) {
    std::string key = "k" + std::to_string(i);
    counts[ring.primary(HashRing::hash_key(key))]++;
  }

  double mean = static_cast<double>(keys) / static_cast<double>(cfg.nodes.size());
  double var = 0.0;
  int min_count = keys, max_count = 0;
  for (const auto& kv : counts) {
    double d = kv.second - mean;
    var += d * d;
    min_count = std::min(min_count, kv.second);
    max_count = std::max(max_count, kv.second);
  }
  var /= static_cast<double>(cfg.nodes.size());
  double sd = std::sqrt(var);

  std::cout << std::fixed << std::setprecision(4);
  std::cout << "{\"vnodes\": " << vnodes << ", \"keys\": " << keys << ", \"nodes\": {";
  bool first = true;
  for (const auto& kv : counts) {
    if (!first) std::cout << ", ";
    first = false;
    std::cout << "\"" << kv.first << "\": " << kv.second;
  }
  std::cout << "}, \"stddev_keys\": " << sd << ", \"stddev_share\": " << sd / keys
            << ", \"min_share\": " << static_cast<double>(min_count) / keys
            << ", \"max_share\": " << static_cast<double>(max_count) / keys << "}\n";
  return 0;
}
