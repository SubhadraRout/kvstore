#include "node_server.h"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <random>
#include <sys/socket.h>
#include <unistd.h>

#include "coordinator.h"
#include "protocol.h"
#include "storage.h"

namespace {
constexpr int kIdleTimeoutMs = 2000;
constexpr size_t kMaxConnectionsHandled = 1000000;
}  // namespace

NodeServer::NodeServer(const Config& cfg, Storage* storage, Coordinator* coordinator,
                       FailureDetector* fd)
    : cfg_(cfg), storage_(storage), coordinator_(coordinator), fd_(fd) {}

NodeServer::~NodeServer() { stop(); }

bool NodeServer::start() {
  listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd_ < 0) return false;

  int one = 1;
  setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

  struct sockaddr_in addr {};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(static_cast<uint16_t>(cfg_.listen_port));
  if (cfg_.listen_host == "0.0.0.0" || cfg_.listen_host.empty()) {
    addr.sin_addr.s_addr = INADDR_ANY;
  } else if (::inet_pton(AF_INET, cfg_.listen_host.c_str(), &addr.sin_addr) != 1) {
    // Fall back to loopback resolution for names like "localhost".
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  }

  if (::bind(listen_fd_, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(listen_fd_);
    listen_fd_ = -1;
    return false;
  }
  if (::listen(listen_fd_, 512) != 0) {
    ::close(listen_fd_);
    listen_fd_ = -1;
    return false;
  }

  // Read back the bound port (useful if port 0 was requested).
  struct sockaddr_in actual {};
  socklen_t alen = sizeof(actual);
  if (::getsockname(listen_fd_, reinterpret_cast<struct sockaddr*>(&actual), &alen) == 0) {
    bound_port_ = ntohs(actual.sin_port);
  } else {
    bound_port_ = cfg_.listen_port;
  }

  stop_.store(false);
  int nthreads = cfg_.threads;
  workers_.reserve(static_cast<size_t>(nthreads));
  for (int i = 0; i < nthreads; i++) {
    workers_.emplace_back([this] { worker_loop(); });
  }
  accept_thread_ = std::thread([this] { accept_loop(); });
  return true;
}

void NodeServer::stop() {
  bool expected = false;
  if (!stop_.compare_exchange_strong(expected, true)) {
    // Already stopping/stopped. Still join if start() ran.
  }
  if (listen_fd_ >= 0) {
    ::shutdown(listen_fd_, SHUT_RDWR);
    ::close(listen_fd_);
    listen_fd_ = -1;
  }
  qcv_.notify_all();
  if (accept_thread_.joinable()) accept_thread_.join();
  {
    std::lock_guard<std::mutex> lk(qmu_);
    for (int fd : queue_) ::close(fd);
    queue_.clear();
  }
  for (auto& t : workers_) {
    if (t.joinable()) t.join();
  }
  workers_.clear();
}

void NodeServer::enqueue(int fd) {
  {
    std::lock_guard<std::mutex> lk(qmu_);
    if (queue_.size() >= kMaxQueued) {
      ::close(fd);
      return;
    }
    queue_.push_back(fd);
  }
  qcv_.notify_one();
}

void NodeServer::accept_loop() {
  while (!stop_.load()) {
    struct pollfd pfd {};
    pfd.fd = listen_fd_;
    pfd.events = POLLIN;
    int pr = ::poll(&pfd, 1, 200);
    if (pr <= 0) continue;
    if (!(pfd.revents & POLLIN)) continue;

    struct sockaddr_in caddr {};
    socklen_t clen = sizeof(caddr);
    int cfd = ::accept(listen_fd_, reinterpret_cast<struct sockaddr*>(&caddr), &clen);
    if (cfd < 0) {
      if (errno == EINTR || errno == EAGAIN) continue;
      if (stop_.load()) break;
      continue;
    }
    int one = 1;
    setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    enqueue(cfd);
  }
}

void NodeServer::worker_loop() {
  for (;;) {
    int fd = -1;
    {
      std::unique_lock<std::mutex> lk(qmu_);
      qcv_.wait(lk, [this] { return stop_.load() || !queue_.empty(); });
      if (stop_.load() && queue_.empty()) return;
      fd = queue_.front();
      queue_.pop_front();
    }
    serve_connection(fd);
    ::close(fd);
  }
}

void NodeServer::serve_connection(int fd) {
  LineReader reader(fd, kIdleTimeoutMs);
  std::string line;
  while (!stop_.load() && reader.read_line(line)) {
    if (line.empty()) continue;
    std::string cmd;
    {
      size_t sp = line.find(' ');
      cmd = sp == std::string::npos ? line : line.substr(0, sp);
    }

    // Fault injection applies only to peer traffic, never to client commands.
    if (cmd.rfind("REPLICA_", 0) == 0 && (cfg_.fault_drop_percent > 0 || cfg_.fault_delay_percent > 0)) {
      thread_local std::mt19937 rng(std::random_device{}());
      if (cfg_.fault_drop_percent > 0 &&
          static_cast<int>(rng() % 100) < cfg_.fault_drop_percent) {
        // Simulated packet loss: close without replying.
        return;
      }
      if (cfg_.fault_delay_percent > 0 &&
          static_cast<int>(rng() % 100) < cfg_.fault_delay_percent) {
        std::this_thread::sleep_for(std::chrono::milliseconds(cfg_.fault_delay_ms));
      }
    }

    std::string resp;
    try {
      resp = handle_line(line);
    } catch (const std::exception&) {
      resp = "ERR_INTERNAL";
    }
    if (!send_all(fd, resp + "\n", 5000)) return;
  }
}

std::string NodeServer::handle_internal(const std::string& cmd, const std::string& rest) {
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
    return "OK " + std::to_string(ts);
  }
  if (cmd == "REPLICA_GET") {
    return format_replica_get(*storage_, trim_copy(rest));
  }
  return "ERR_BAD_COMMAND";
}

std::string NodeServer::handle_line(const std::string& raw_line) {
  std::string line = trim_copy(raw_line);
  if (line.empty()) return "ERR_BAD_COMMAND";
  size_t sp = line.find(' ');
  std::string cmd = sp == std::string::npos ? line : line.substr(0, sp);
  std::string rest = sp == std::string::npos ? std::string() : line.substr(sp + 1);

  if (cmd == "PING") return "PONG " + cfg_.node_id;
  if (cmd == "REPLICA_PUT" || cmd == "REPLICA_GET" || cmd == "REPLICA_DELETE") {
    return handle_internal(cmd, rest);
  }
  if (cmd == "PUT" || cmd == "GET" || cmd == "DELETE" || cmd == "STATUS") {
    return coordinator_->handle_line(line);
  }
  return "ERR_BAD_COMMAND";
}
