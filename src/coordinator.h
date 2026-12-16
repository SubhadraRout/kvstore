#pragma once
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "config.h"
#include "hash_ring.h"
#include "storage.h"

class FailureDetector;

// Abstract transport to reach a replica. Production uses TCP; unit tests
// substitute a mock so quorum logic can be tested without real sockets.
class ReplicaTransport {
 public:
  virtual ~ReplicaTransport() = default;
  // Sends one request line to the node and reads one response line.
  // ok=false if no response arrived; timed_out tells a timeout from a hard error.
  virtual std::string send(const NodeInfo& node, const std::string& request, int timeout_ms,
                           bool& ok, bool& timed_out) = 0;
};

class TcpReplicaTransport : public ReplicaTransport {
 public:
  std::string send(const NodeInfo& node, const std::string& request, int timeout_ms, bool& ok,
                   bool& timed_out) override;
};

// Response of REPLICA_GET, parsed.
struct ReplicaRead {
  enum Kind { Value, Tombstone, NotFound, Invalid };
  Kind kind = Invalid;
  Entry entry;  // valid for Value and Tombstone
};

std::string format_replica_get(const Storage& storage, const std::string& key);
ReplicaRead parse_replica_get(const std::string& line);

// Parses "key value ts node_id" (value may contain spaces, even be empty).
// `rest` is the text after the command word.
bool parse_replica_write(const std::string& rest, std::string& key, std::string& value,
                         uint64_t& ts, std::string& node_id);

// Parses "key ts node_id" for REPLICA_DELETE (tombstones carry no value).
bool parse_replica_delete(const std::string& rest, std::string& key, uint64_t& ts,
                          std::string& node_id);

// Write a specific version (value or tombstone) to one replica. Used by read repair.
bool repair_replica(const Config& cfg, Storage* storage, ReplicaTransport* transport,
                    const std::string& node_id, const std::string& key, const Entry& e,
                    int timeout_ms);

// Coordinates a request from a client:
//  - picks the preference list (N replicas) from the hash ring
//  - skips replicas the failure detector marked down
//  - writes: parallel REPLICA_PUT/DELETE, returns "OK <ts>" after W acks;
//            slower replicas finish in the background
//  - reads:  parallel REPLICA_GET, returns the newest version after R responses,
//            and repairs stale replicas (synchronously for replicas already
//            observed, in the background for replies that arrive later)
class Coordinator {
 public:
  Coordinator(const Config& cfg, Storage* storage, const FailureDetector* fd,
              std::shared_ptr<ReplicaTransport> transport);

  // Client-facing commands (PUT / GET / DELETE / STATUS).
  std::string handle_line(const std::string& line);
  std::string put(const std::string& key, const std::string& value);
  std::string get(const std::string& key);
  std::string del(const std::string& key);
  std::string status();

  uint64_t next_timestamp();
  uint64_t read_repairs() const { return read_repairs_->load(); }
  uint64_t replica_puts() const { return replica_puts_.load(); }
  const HashRing& ring() const { return ring_; }

 private:
  struct FanoutReply {
    std::string node;
    std::string line;
    bool ok = false;
    bool timed_out = false;
    bool good = false;
  };

  struct FanoutState {
    std::mutex mu;
    std::condition_variable cv;
    std::vector<FanoutReply> replies;
    size_t done = 0;
    size_t good = 0;
  };

  std::vector<std::string> live_replicas(const std::string& key) const;
  std::shared_ptr<FanoutState> fanout(const std::vector<std::string>& replicas,
                                      const std::string& request, size_t needed,
                                      bool count_ok_prefix_only, int timeout_ms);
  std::string local_replica_command(const std::string& request);

  Config cfg_;
  Storage* storage_;
  const FailureDetector* fd_;
  std::shared_ptr<ReplicaTransport> transport_;
  HashRing ring_;
  std::atomic<uint64_t> last_ts_{0};
  std::shared_ptr<std::atomic<uint64_t>> read_repairs_ = std::make_shared<std::atomic<uint64_t>>(0);
  std::atomic<uint64_t> replica_puts_{0};
};
