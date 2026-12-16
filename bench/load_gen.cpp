// Load generator for the KV store.
// Modes:
//   --mode preload : write keys k0..k{count-1} (value-size bytes)
//   --mode run     : run a mixed read/write workload for --duration seconds
// Prints one JSON object to stdout (or --out file).
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include "protocol.h"

namespace {

using Clock = std::chrono::steady_clock;

struct Options {
  std::string host = "127.0.0.1";
  int port = 7001;
  int threads = 8;
  double duration = 3.0;
  double read_ratio = 0.5;
  int value_size = 100;
  int keys = 10000;
  std::string dist = "uniform";  // uniform | zipf
  double zipf_s = 1.01;
  std::string mode = "run";  // run | preload
  int count = 10000;         // preload count
  int window_ms = 1000;
  int timeout_ms = 5000;
  std::string out;
};

uint64_t now_us() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(Clock::now().time_since_epoch()).count());
}

double percentile_us(const std::vector<uint64_t>& sorted, double p) {
  if (sorted.empty()) return 0.0;
  double idx = std::ceil(p * static_cast<double>(sorted.size())) - 1.0;
  if (idx < 0) idx = 0;
  size_t i = static_cast<size_t>(idx);
  if (i >= sorted.size()) i = sorted.size() - 1;
  return static_cast<double>(sorted[i]) / 1000.0;  // ms
}

std::string make_value(int size) {
  return std::string(static_cast<size_t>(std::max(1, size)), 'v');
}

// Persistent connection with automatic reconnect.
struct Client {
  std::string host;
  int port;
  int timeout_ms;
  int fd = -1;

  Client(std::string h, int p, int t) : host(std::move(h)), port(p), timeout_ms(t) {}
  ~Client() { close(); }
  void close() {
    if (fd >= 0) {
      ::close(fd);
      fd = -1;
    }
  }
  bool ensure() {
    if (fd >= 0) return true;
    fd = connect_tcp(host, port, timeout_ms);
    return fd >= 0;
  }
  // Returns response line; sets ok=false if no valid response.
  std::string call(const std::string& line, bool& ok) {
    ok = false;
    for (int attempt = 0; attempt < 2; attempt++) {
      if (!ensure()) return "";
      if (!send_all(fd, line + "\n", timeout_ms)) {
        close();
        continue;
      }
      LineReader reader(fd, timeout_ms);
      std::string resp;
      if (!reader.read_line(resp)) {
        close();
        continue;
      }
      ok = true;
      return resp;
    }
    return "";
  }
};

struct WindowStat {
  uint64_t ns = 0;
  uint64_t ok = 0;
  uint64_t err = 0;
};

struct ThreadResult {
  uint64_t ok = 0;
  uint64_t err = 0;
  std::vector<uint64_t> lat_us;
  std::vector<WindowStat> windows;
};

class ZipfSampler {
 public:
  ZipfSampler(int n, double s) : cdf_(static_cast<size_t>(n)) {
    double sum = 0.0;
    for (int i = 0; i < n; i++) {
      sum += 1.0 / std::pow(static_cast<double>(i + 1), s);
      cdf_[i] = sum;
    }
  }
  int sample(std::mt19937_64& rng) const {
    std::uniform_real_distribution<double> u(0.0, cdf_.back());
    double x = u(rng);
    auto it = std::lower_bound(cdf_.begin(), cdf_.end(), x);
    return static_cast<int>(it - cdf_.begin());
  }

 private:
  std::vector<double> cdf_;
};

int preload(const Options& o) {
  int count = o.count;
  int nthreads = std::max(1, o.threads);
  std::vector<std::thread> threads;
  std::vector<uint64_t> ok(nthreads, 0), err(nthreads, 0);
  std::string value = make_value(o.value_size);
  auto t0 = Clock::now();
  for (int t = 0; t < nthreads; t++) {
    threads.emplace_back([&, t]() {
      Client c(o.host, o.port, o.timeout_ms);
      int chunk = (count + nthreads - 1) / nthreads;
      int begin = t * chunk;
      int end = std::min(count, begin + chunk);
      for (int i = begin; i < end; i++) {
        bool good = false;
        std::string resp = c.call("PUT k" + std::to_string(i) + " " + value, good);
        if (good && resp.rfind("OK", 0) == 0)
          ok[t]++;
        else
          err[t]++;
      }
    });
  }
  for (auto& th : threads) th.join();
  double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  uint64_t total_ok = 0, total_err = 0;
  for (int t = 0; t < nthreads; t++) {
    total_ok += ok[t];
    total_err += err[t];
  }
  std::cout << "PRELOAD ok=" << total_ok << " err=" << total_err << " elapsed_s=" << std::fixed
            << std::setprecision(3) << secs << " ops_s=" << (secs > 0 ? total_ok / secs : 0.0)
            << "\n";
  return total_err == 0 ? 0 : 1;
}

int run(const Options& o) {
  ZipfSampler zipf(o.keys, o.zipf_s);
  bool use_zipf = (o.dist == "zipf");
  int nthreads = std::max(1, o.threads);
  int nwindows = static_cast<int>(std::ceil(o.duration * 1000.0 / o.window_ms)) + 1;

  std::vector<ThreadResult> results(static_cast<size_t>(nthreads));
  std::vector<std::thread> threads;
  std::atomic<bool> start_flag{false};
  auto t0 = Clock::now();
  std::string value = make_value(o.value_size);

  for (int t = 0; t < nthreads; t++) {
    threads.emplace_back([&, t]() {
      while (!start_flag.load()) std::this_thread::yield();
      Client c(o.host, o.port, o.timeout_ms);
      std::mt19937_64 rng(1234567ULL + static_cast<uint64_t>(t) * 7919ULL);
      std::uniform_real_distribution<double> u01(0.0, 1.0);
      auto& res = results[static_cast<size_t>(t)];
      res.windows.resize(static_cast<size_t>(nwindows));
      auto start = Clock::now();
      auto end = start + std::chrono::duration_cast<Clock::duration>(
                             std::chrono::duration<double>(o.duration));
      int key_idx;
      bool is_read;
      uint64_t op_seq = 0;
      while (true) {
        auto now = Clock::now();
        if (now >= end) break;
        key_idx = use_zipf ? zipf.sample(rng)
                           : static_cast<int>(rng() % static_cast<uint64_t>(o.keys));
        is_read = u01(rng) < o.read_ratio;
        std::string req = is_read ? ("GET k" + std::to_string(key_idx))
                                  : ("PUT k" + std::to_string(key_idx) + " " + value);
        uint64_t t_start = now_us();
        bool io_ok = false;
        std::string resp = c.call(req, io_ok);
        uint64_t t_end = now_us();
        bool good = false;
        if (io_ok) {
          if (is_read)
            good = (resp.rfind("VALUE", 0) == 0 || resp == "NOT_FOUND");
          else
            good = (resp.rfind("OK", 0) == 0);
        }
        op_seq++;
        int wi = static_cast<int>(
            std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count() /
            o.window_ms);
        if (wi < 0) wi = 0;
        if (wi >= nwindows) wi = nwindows - 1;
        auto& ws = res.windows[static_cast<size_t>(wi)];
        ws.ns += (t_end - t_start) * 1000ULL;
        if (good) {
          res.ok++;
          ws.ok++;
          res.lat_us.push_back(t_end - t_start);
        } else {
          res.err++;
          ws.err++;
        }
        (void)op_seq;
      }
    });
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  t0 = Clock::now();
  start_flag.store(true);
  for (auto& th : threads) th.join();
  double elapsed = std::chrono::duration<double>(Clock::now() - t0).count();

  uint64_t total_ok = 0, total_err = 0;
  std::vector<uint64_t> lat;
  std::vector<WindowStat> wins(static_cast<size_t>(nwindows));
  for (auto& r : results) {
    total_ok += r.ok;
    total_err += r.err;
    lat.insert(lat.end(), r.lat_us.begin(), r.lat_us.end());
    for (size_t i = 0; i < r.windows.size() && i < wins.size(); i++) {
      wins[i].ns += r.windows[i].ns;
      wins[i].ok += r.windows[i].ok;
      wins[i].err += r.windows[i].err;
    }
  }
  std::sort(lat.begin(), lat.end());
  double throughput = elapsed > 0 ? static_cast<double>(total_ok) / elapsed : 0.0;

  std::ostringstream js;
  js << std::fixed << std::setprecision(4);
  js << "{\n";
  js << "  \"mode\": \"run\",\n";
  js << "  \"threads\": " << nthreads << ",\n";
  js << "  \"duration_s\": " << std::setprecision(3) << elapsed << ",\n";
  js << "  \"read_ratio\": " << std::setprecision(2) << o.read_ratio << ",\n";
  js << "  \"dist\": \"" << o.dist << "\",\n";
  js << "  \"keys\": " << o.keys << ",\n";
  js << "  \"value_size\": " << o.value_size << ",\n";
  js << "  \"ops_ok\": " << total_ok << ",\n";
  js << "  \"ops_err\": " << total_err << ",\n";
  js << "  \"throughput_ops_s\": " << std::setprecision(2) << throughput << ",\n";
  js << std::setprecision(4);
  js << "  \"p50_ms\": " << percentile_us(lat, 0.50) << ",\n";
  js << "  \"p95_ms\": " << percentile_us(lat, 0.95) << ",\n";
  js << "  \"p99_ms\": " << percentile_us(lat, 0.99) << ",\n";
  js << "  \"p999_ms\": " << percentile_us(lat, 0.999) << ",\n";
  js << "  \"windows\": [";
  bool first = true;
  for (size_t i = 0; i < wins.size(); i++) {
    const auto& w = wins[i];
    if (w.ok == 0 && w.err == 0) continue;
    if (!first) js << ", ";
    first = false;
    double avg_ms = w.ok > 0 ? static_cast<double>(w.ns) / w.ok / 1e6 : 0.0;
    js << "{\"t_s\": " << std::setprecision(2) << (i * o.window_ms / 1000.0)
       << ", \"ops_ok\": " << w.ok << ", \"ops_err\": " << w.err << ", \"avg_ms\": "
       << std::setprecision(4) << avg_ms << "}";
  }
  js << "]\n}\n";

  if (!o.out.empty()) {
    std::ofstream f(o.out);
    f << js.str();
  } else {
    std::cout << js.str();
  }
  return 0;
}

void usage() {
  std::cerr << "Usage: load_gen [--host H] [--port P] [--threads N] [--duration S]\n"
               "  [--read-ratio R] [--value-size B] [--keys N] [--dist uniform|zipf]\n"
               "  [--zipf-s S] [--mode run|preload] [--count N] [--window-ms MS]\n"
               "  [--timeout MS] [--out FILE]\n";
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGPIPE, SIG_IGN);
  Options o;
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) {
        usage();
        std::exit(2);
      }
      return argv[++i];
    };
    if (a == "--host") o.host = next();
    else if (a == "--port") o.port = std::atoi(next().c_str());
    else if (a == "--threads") o.threads = std::atoi(next().c_str());
    else if (a == "--duration") o.duration = std::atof(next().c_str());
    else if (a == "--read-ratio") o.read_ratio = std::atof(next().c_str());
    else if (a == "--value-size") o.value_size = std::atoi(next().c_str());
    else if (a == "--keys") o.keys = std::atoi(next().c_str());
    else if (a == "--dist") o.dist = next();
    else if (a == "--zipf-s") o.zipf_s = std::atof(next().c_str());
    else if (a == "--mode") o.mode = next();
    else if (a == "--count") o.count = std::atoi(next().c_str());
    else if (a == "--window-ms") o.window_ms = std::atoi(next().c_str());
    else if (a == "--timeout") o.timeout_ms = std::atoi(next().c_str());
    else if (a == "--out") o.out = next();
    else {
      usage();
      return 2;
    }
  }
  if (o.mode == "preload") return preload(o);
  if (o.mode == "run") return run(o);
  usage();
  return 2;
}
