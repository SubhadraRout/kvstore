#pragma once
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>

// A single stored version of a key. Deletes are stored as tombstones so a
// stale replica can never resurrect a deleted key during read repair.
struct Entry {
  std::string value;
  uint64_t timestamp = 0;
  std::string node_id;
  bool tombstone = false;
};

// LWW order: higher timestamp wins; node id breaks ties (lexicographic).
bool version_newer(const Entry& a, const Entry& b);
bool version_equal(const Entry& a, const Entry& b);

struct StorageOptions {
  std::string data_dir;
  std::string fsync_policy = "each";  // "each" = fsync every write; "interval" = periodic
  int fsync_interval_ms = 10;
  uint64_t snapshot_wal_bytes = 4ULL * 1024 * 1024;  // snapshot when WAL reaches this size
  uint64_t tombstone_retention_ms = 600000;           // GC tombstones older than this
};

// Storage engine:
//  - in-memory hash map split into 16 stripes, each with its own mutex
//  - write-ahead log (checksummed records) for durability
//  - periodic snapshots; recovery = latest snapshot + WAL replay
class Storage {
 public:
  explicit Storage(const StorageOptions& opts);
  ~Storage();
  Storage(const Storage&) = delete;
  Storage& operator=(const Storage&) = delete;

  // Applies the entry if it is newer than the current one (LWW). The WAL record
  // is written and synced (per policy) before the map is updated.
  // Returns true if applied, false if the stored version is newer or equal.
  bool apply(const std::string& key, const Entry& e);

  // Raw entry, may be a tombstone. nullopt if key never existed (or GC'd).
  std::optional<Entry> get_raw(const std::string& key) const;

  // Live value. nullopt if missing or deleted.
  std::optional<std::string> get(const std::string& key) const;

  // Number of live (non-tombstone) keys.
  size_t live_keys() const { return live_keys_.load(); }

  // Highest entry timestamp seen on this replica (used to keep coordinator
  // timestamps above versions written by other nodes).
  uint64_t max_timestamp() const { return max_ts_.load(); }

  void flush();
  void take_snapshot();
  void run_gc();
  uint64_t now_ms() const;

  struct RecoveryStats {
    size_t snapshot_entries = 0;
    size_t wal_records = 0;
    uint64_t truncated_bytes = 0;
  };
  RecoveryStats recovery_stats() const { return stats_; }

  static constexpr size_t kStripes = 16;

 private:
  struct Stripe {
    mutable std::mutex mu;
    std::unordered_map<std::string, Entry> map;
  };

  size_t stripe_index(const std::string& key) const;
  void observe_timestamp(uint64_t ts);
  void recover();
  void load_snapshot();
  void replay_wal();
  void append_wal_locked(const std::string& key, const Entry& e);
  void fsync_wal_locked();
  void do_snapshot_locked();
  void maybe_trigger_snapshot();
  void fsync_loop();
  void gc_loop();
  bool wait_for_stop(int ms);

  StorageOptions opts_;
  std::string wal_path_;
  std::string snap_path_;
  std::string tmp_snap_path_;
  int wal_fd_ = -1;
  uint64_t last_synced_wal_bytes_ = 0;  // guarded by wal_mu_

  std::array<Stripe, kStripes> stripes_;
  mutable std::mutex snap_mu_;
  mutable std::mutex wal_mu_;
  std::atomic<uint64_t> wal_bytes_{0};
  std::atomic<uint64_t> live_keys_{0};
  std::atomic<uint64_t> max_ts_{0};
  std::atomic<bool> snapshotting_{false};
  std::atomic<bool> stop_{false};
  std::mutex stop_mu_;
  std::condition_variable stop_cv_;

  RecoveryStats stats_;
  std::thread fsync_thread_;
  std::thread gc_thread_;
};
