#include <csignal>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include <string>
#include <unistd.h>
#include <vector>

#include "protocol.h"

namespace {

void usage(const char* prog) {
  std::cerr << "Usage: " << prog
            << " [--host HOST] [--port PORT] [--timeout MS] [COMMAND ...]\n"
            << "  With no COMMAND, reads commands from stdin (one per line).\n"
            << "  Examples:\n"
            << "    " << prog << " --port 7001 PUT user:42 alice\n"
            << "    " << prog << " --port 7001 GET user:42\n"
            << "    " << prog << " --port 7001 STATUS\n";
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGPIPE, SIG_IGN);

  std::string host = "127.0.0.1";
  int port = 7001;
  int timeout_ms = 2000;
  std::vector<std::string> command;

  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    if (a == "--host" || a == "-h") {
      if (i + 1 >= argc) { usage(argv[0]); return 2; }
      host = argv[++i];
    } else if (a == "--port" || a == "-p") {
      if (i + 1 >= argc) { usage(argv[0]); return 2; }
      port = std::atoi(argv[++i]);
    } else if (a == "--timeout") {
      if (i + 1 >= argc) { usage(argv[0]); return 2; }
      timeout_ms = std::atoi(argv[++i]);
    } else if (a == "--help") {
      usage(argv[0]);
      return 0;
    } else {
      command.push_back(a);
      for (int j = i + 1; j < argc; j++) command.push_back(argv[j]);
      break;
    }
  }

  auto run_one = [&](const std::string& line, bool print_errors) -> bool {
    IoResult r = tcp_request(host, port, line, timeout_ms);
    if (!r.ok) {
      if (print_errors) {
        std::cerr << (r.timed_out ? "ERR_TIMEOUT (client)" : "ERR_CONNECTION") << "\n";
      }
      return false;
    }
    std::cout << r.line << "\n";
    return r.line.rfind("ERR", 0) != 0;
  };

  if (!command.empty()) {
    std::string line;
    for (size_t i = 0; i < command.size(); i++) {
      if (i) line += ' ';
      line += command[i];
    }
    return run_one(line, true) ? 0 : 1;
  }

  bool tty = ::isatty(STDIN_FILENO) != 0;
  std::string line;
  for (;;) {
    if (tty) {
      std::cout << "kv> " << std::flush;
    }
    if (!std::getline(std::cin, line)) break;
    line = trim_copy(line);
    if (line.empty()) continue;
    if (line == "quit" || line == "exit") break;
    run_one(line, true);
  }
  return 0;
}
