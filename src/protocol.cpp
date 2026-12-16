#include "protocol.h"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

namespace {

constexpr size_t kMaxLineBytes = 32 * 1024 * 1024;

int64_t now_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

int remaining_ms(int64_t deadline) {
  int64_t r = deadline - now_ms();
  return r <= 0 ? 0 : static_cast<int>(r);
}

}  // namespace

int connect_tcp(const std::string& host, int port, int timeout_ms) {
  struct addrinfo hints {};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo* res = nullptr;
  std::string port_str = std::to_string(port);
  if (getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0 || !res) {
    return -1;
  }

  int64_t deadline = now_ms() + timeout_ms;
  int result = -1;
  for (struct addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
    int fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) continue;

    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);

    int rc = ::connect(fd, ai->ai_addr, ai->ai_addrlen);
    if (rc == 0) {
      result = fd;
      break;
    }
    if (errno != EINPROGRESS) {
      ::close(fd);
      continue;
    }

    int rem = remaining_ms(deadline);
    if (rem <= 0) {
      ::close(fd);
      result = -2;
      break;
    }
    struct pollfd pfd {};
    pfd.fd = fd;
    pfd.events = POLLOUT;
    int pr = ::poll(&pfd, 1, rem);
    if (pr == 0) {
      ::close(fd);
      result = -2;  // timeout on this address; try next if any, but remember timeout
      continue;
    }
    if (pr < 0) {
      if (errno == EINTR) {
        // retry once with remaining time
        pr = ::poll(&pfd, 1, remaining_ms(deadline) > 0 ? remaining_ms(deadline) : 1);
      }
      if (pr <= 0) {
        ::close(fd);
        continue;
      }
    }
    int so_err = 0;
    socklen_t len = sizeof(so_err);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &len) == 0 && so_err == 0) {
      result = fd;
      break;
    }
    ::close(fd);
  }
  freeaddrinfo(res);

  if (result >= 0) {
    int one = 1;
    setsockopt(result, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
  }
  return result;
}

bool send_all(int fd, const std::string& data, int timeout_ms) {
  int64_t deadline = now_ms() + timeout_ms;
  size_t sent = 0;
  while (sent < data.size()) {
    ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
    if (n > 0) {
      sent += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      int rem = remaining_ms(deadline);
      if (rem <= 0) return false;
      struct pollfd pfd {};
      pfd.fd = fd;
      pfd.events = POLLOUT;
      int pr = ::poll(&pfd, 1, rem);
      if (pr <= 0) {
        if (pr < 0 && errno == EINTR) continue;
        return false;
      }
      continue;
    }
    return false;
  }
  return true;
}

LineReader::LineReader(int fd, int timeout_ms) : fd_(fd), timeout_ms_(timeout_ms) {}

bool LineReader::fill() {
  char tmp[8192];
  int64_t deadline = now_ms() + timeout_ms_;
  for (;;) {
    int rem = remaining_ms(deadline);
    if (rem <= 0) {
      timed_out_ = true;
      return false;
    }
    struct pollfd pfd {};
    pfd.fd = fd_;
    pfd.events = POLLIN;
    int pr = ::poll(&pfd, 1, rem);
    if (pr < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    if (pr == 0) {
      timed_out_ = true;
      return false;
    }
    ssize_t n = ::recv(fd_, tmp, sizeof(tmp), 0);
    if (n > 0) {
      if (pos_ > 0) {
        buf_.erase(0, pos_);
        pos_ = 0;
      }
      buf_.append(tmp, static_cast<size_t>(n));
      return true;
    }
    if (n == 0) return false;  // EOF
    if (errno == EINTR) continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK) continue;
    return false;
  }
}

bool LineReader::read_line(std::string& out) {
  for (;;) {
    size_t nl = buf_.find('\n', pos_);
    if (nl != std::string::npos) {
      out = buf_.substr(pos_, nl - pos_);
      pos_ = nl + 1;
      if (!out.empty() && out.back() == '\r') out.pop_back();
      return true;
    }
    if (buf_.size() - pos_ > kMaxLineBytes) return false;  // line too long
    if (!fill()) return false;
  }
}

IoResult tcp_request(const std::string& host, int port, const std::string& line, int timeout_ms) {
  IoResult res;
  int fd = connect_tcp(host, port, timeout_ms);
  if (fd < 0) {
    res.timed_out = (fd == -2);
    return res;
  }
  if (!send_all(fd, line + "\n", timeout_ms)) {
    ::close(fd);
    return res;
  }
  LineReader reader(fd, timeout_ms);
  bool ok = reader.read_line(res.line);
  res.timed_out = reader.timed_out();
  res.ok = ok;
  ::close(fd);
  return res;
}

std::string trim_copy(const std::string& s) {
  size_t b = 0;
  while (b < s.size() && (s[b] == ' ' || s[b] == '\t' || s[b] == '\r' || s[b] == '\n')) b++;
  size_t e = s.size();
  while (e > b && (s[e - 1] == ' ' || s[e - 1] == '\t' || s[e - 1] == '\r' || s[e - 1] == '\n')) e--;
  return s.substr(b, e - b);
}
