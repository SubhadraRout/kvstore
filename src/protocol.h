#pragma once
#include <cstdint>
#include <string>

// ---------- Low-level TCP helpers (POSIX sockets + poll, no external deps) ----------

// Connect to host:port with a timeout. Returns fd >= 0, or -1 on error, -2 on timeout.
int connect_tcp(const std::string& host, int port, int timeout_ms);

// Send the whole buffer within timeout_ms. Returns false on error/timeout.
bool send_all(int fd, const std::string& data, int timeout_ms);

// Reads newline-delimited lines from a socket with a per-read timeout.
class LineReader {
 public:
  LineReader(int fd, int timeout_ms);
  // Reads one line, stripping trailing '\n' and '\r'. Returns false on EOF/error/timeout.
  bool read_line(std::string& out);
  bool timed_out() const { return timed_out_; }

 private:
  bool fill();

  int fd_;
  int timeout_ms_;
  std::string buf_;
  size_t pos_ = 0;
  bool timed_out_ = false;
};

struct IoResult {
  std::string line;
  bool ok = false;
  bool timed_out = false;
};

// One request/response exchange over a fresh TCP connection.
IoResult tcp_request(const std::string& host, int port, const std::string& line, int timeout_ms);

// ---------- Text helpers ----------

std::string trim_copy(const std::string& s);
