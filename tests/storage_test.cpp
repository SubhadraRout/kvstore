#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <string>

#include "crc32.h"
#include "storage.h"

namespace fs = std::filesystem;

namespace {

struct TempDir {
  std::string path;
  TempDir() {
    static std::atomic<int> counter{0};
    auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
    path = (fs::temp_directory_path() /
            ("kvstore_test_" + std::to_string(stamp) + "_" + std::to_string(counter++)))
               .string();
    fs::create_directories(path);
  }
  ~TempDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
};

StorageOptions base_options(const std::string& dir) {
  StorageOptions o;
  o.data_dir = dir;
  o.fsync_policy = "each";
  o.snapshot_wal_bytes = 1ULL << 30;  // effectively disabled unless a test overrides
  o.tombstone_retention_ms = 600000;
  return o;
}

void append_bytes(const std::string& path, const std::string& bytes) {
  std::ofstream out(path, std::ios::binary | std::ios::app);
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

}  // namespace

TEST(Crc32, KnownVector) {
  EXPECT_EQ(crc32("123456789", 9), 0xCBF43926u);
  EXPECT_EQ(crc32("", 0), 0u);
}

TEST(Storage, BasicPutGetAndLWW) {
  TempDir dir;
  Storage s(base_options(dir.path));
  EXPECT_FALSE(s.get("missing").has_value());
  EXPECT_TRUE(s.apply("k", {"v1", 100, "A", false}));
  ASSERT_TRUE(s.get("k").has_value());
  EXPECT_EQ(*s.get("k"), "v1");

  // Older timestamp is rejected.
  EXPECT_FALSE(s.apply("k", {"v0", 99, "Z", false}));
  EXPECT_EQ(*s.get("k"), "v1");

  // Same timestamp: higher node id wins.
  EXPECT_TRUE(s.apply("k", {"v2", 100, "B", false}));
  EXPECT_EQ(*s.get("k"), "v2");
  EXPECT_FALSE(s.apply("k", {"v3", 100, "A", false}));
  EXPECT_EQ(*s.get("k"), "v2");

  // Tombstone hides the key and blocks stale resurrection.
  EXPECT_TRUE(s.apply("k", {"", 101, "A", true}));
  EXPECT_FALSE(s.get("k").has_value());
  EXPECT_TRUE(s.get_raw("k").has_value());
  EXPECT_TRUE(s.get_raw("k")->tombstone);
  EXPECT_EQ(s.live_keys(), 0u);
  EXPECT_FALSE(s.apply("k", {"old", 100, "Z", false}));
  EXPECT_FALSE(s.get("k").has_value());

  // A newer put resurrects it.
  EXPECT_TRUE(s.apply("k", {"new", 102, "A", false}));
  ASSERT_TRUE(s.get("k").has_value());
  EXPECT_EQ(*s.get("k"), "new");
  EXPECT_EQ(s.live_keys(), 1u);
}

TEST(Storage, WalRecoveryRestoresStateAndVersions) {
  TempDir dir;
  auto opts = base_options(dir.path);
  std::map<std::string, Entry> expected;
  int applied = 0;
  {
    Storage s(opts);
    for (int i = 0; i < 300; i++) {
      std::string key = "k" + std::to_string(i % 60);
      Entry e;
      e.value = "value-" + std::to_string(i);
      e.timestamp = static_cast<uint64_t>(i + 1);
      e.node_id = (i % 2 == 0) ? "A" : "B";
      e.tombstone = (i % 7 == 0 && i > 0);
      if (e.tombstone) e.value.clear();
      if (s.apply(key, e)) {
        expected[key] = e;
        applied++;
      }
    }
    EXPECT_GT(applied, 250);
    EXPECT_EQ(s.live_keys(), 60u - 8u);  // keys that ended as tombstones
  }
  {
    Storage s(opts);
    auto stats = s.recovery_stats();
    EXPECT_EQ(stats.snapshot_entries, 0u);
    EXPECT_EQ(stats.truncated_bytes, 0u);
    EXPECT_GT(stats.wal_records, 250u);
    for (const auto& kv : expected) {
      auto raw = s.get_raw(kv.first);
      ASSERT_TRUE(raw.has_value()) << kv.first;
      EXPECT_EQ(raw->timestamp, kv.second.timestamp);
      EXPECT_EQ(raw->node_id, kv.second.node_id);
      EXPECT_EQ(raw->tombstone, kv.second.tombstone);
      EXPECT_EQ(raw->value, kv.second.value);
    }
    // Recovered versions still reject stale writes.
    EXPECT_FALSE(s.apply("k0", {"stale", 1, "A", false}));
  }
}

TEST(Storage, TearsAtWalTailAreTruncated) {
  TempDir dir;
  auto opts = base_options(dir.path);
  {
    Storage s(opts);
    for (int i = 0; i < 10; i++) {
      s.apply("key" + std::to_string(i), {"v" + std::to_string(i), static_cast<uint64_t>(i + 1), "A", false});
    }
  }
  std::string wal = dir.path + "/wal.log";
  uint64_t size_before = fs::file_size(wal);
  append_bytes(wal, std::string("\xde\xad\xbe\xef", 4));  // partial header from a crash
  EXPECT_EQ(fs::file_size(wal), size_before + 4);

  {
    Storage s(opts);
    auto stats = s.recovery_stats();
    EXPECT_EQ(stats.truncated_bytes, 4u);
    EXPECT_EQ(stats.wal_records, 10u);
    EXPECT_EQ(fs::file_size(wal), size_before);
    for (int i = 0; i < 10; i++) {
      ASSERT_TRUE(s.get("key" + std::to_string(i)).has_value());
      EXPECT_EQ(*s.get("key" + std::to_string(i)), "v" + std::to_string(i));
    }
    // New writes after truncation are durable too.
    s.apply("after", {"ok", 1000, "A", false});
  }
  {
    Storage s(opts);
    EXPECT_EQ(s.recovery_stats().truncated_bytes, 0u);
    EXPECT_EQ(s.recovery_stats().wal_records, 11u);
    EXPECT_EQ(*s.get("after"), "ok");
  }
}

TEST(Storage, CorruptedWalRecordIsDetectedAndSkipped) {
  TempDir dir;
  auto opts = base_options(dir.path);
  {
    Storage s(opts);
    for (int i = 0; i < 10; i++) {
      s.apply("key" + std::to_string(i), {"v" + std::to_string(i), static_cast<uint64_t>(i + 1), "A", false});
    }
  }
  std::string wal = dir.path + "/wal.log";
  uint64_t size_before = fs::file_size(wal);
  {
    // Flip one bit in the last record's payload.
    std::fstream f(wal, std::ios::binary | std::ios::in | std::ios::out);
    f.seekp(static_cast<std::streamoff>(size_before - 1));
    char c = 0;
    f.seekg(static_cast<std::streamoff>(size_before - 1));
    f.read(&c, 1);
    c ^= 0x01;
    f.seekp(static_cast<std::streamoff>(size_before - 1));
    f.write(&c, 1);
  }
  {
    Storage s(opts);
    auto stats = s.recovery_stats();
    EXPECT_GT(stats.truncated_bytes, 0u);
    EXPECT_EQ(stats.wal_records, 9u);
    // Records before the corrupt one are intact; the corrupt one is dropped.
    for (int i = 0; i < 9; i++) {
      EXPECT_TRUE(s.get("key" + std::to_string(i)).has_value()) << i;
    }
    EXPECT_FALSE(s.get("key9").has_value());
    EXPECT_LT(fs::file_size(wal), size_before);
  }
}

TEST(Storage, ExplicitSnapshotThenWalReplay) {
  TempDir dir;
  auto opts = base_options(dir.path);
  {
    Storage s(opts);
    for (int i = 0; i < 20; i++) {
      s.apply("k" + std::to_string(i), {"v" + std::to_string(i), static_cast<uint64_t>(i + 1), "A", false});
    }
    s.take_snapshot();
    EXPECT_TRUE(fs::exists(dir.path + "/snapshot.dat"));
    EXPECT_EQ(fs::file_size(dir.path + "/wal.log"), 0u);
    for (int i = 20; i < 30; i++) {
      s.apply("k" + std::to_string(i), {"v" + std::to_string(i), static_cast<uint64_t>(i + 1), "A", false});
    }
    s.apply("k5", {"", 500, "B", true});
  }
  {
    Storage s(opts);
    auto stats = s.recovery_stats();
    EXPECT_EQ(stats.snapshot_entries, 20u);
    EXPECT_EQ(stats.wal_records, 11u);
    EXPECT_EQ(stats.truncated_bytes, 0u);
    for (int i = 0; i < 30; i++) {
      if (i == 5) {
        EXPECT_FALSE(s.get("k5").has_value());
      } else {
        ASSERT_TRUE(s.get("k" + std::to_string(i)).has_value()) << i;
        EXPECT_EQ(*s.get("k" + std::to_string(i)), "v" + std::to_string(i));
      }
    }
    EXPECT_EQ(s.live_keys(), 29u);
  }
}

TEST(Storage, AutomaticSnapshotWhenWalExceedsThreshold) {
  TempDir dir;
  auto opts = base_options(dir.path);
  opts.snapshot_wal_bytes = 600;  // force many small snapshots
  const int kKeys = 150;
  {
    Storage s(opts);
    for (int i = 0; i < kKeys; i++) {
      s.apply("key-" + std::to_string(i), {"value-" + std::to_string(i), static_cast<uint64_t>(i + 1), "A", false});
    }
    EXPECT_TRUE(fs::exists(dir.path + "/snapshot.dat"));
    EXPECT_LT(fs::file_size(dir.path + "/wal.log"), 2000u);
  }
  {
    Storage s(opts);
    EXPECT_GT(s.recovery_stats().snapshot_entries, 0u);
    EXPECT_EQ(s.live_keys(), static_cast<size_t>(kKeys));
    for (int i = 0; i < kKeys; i++) {
      ASSERT_TRUE(s.get("key-" + std::to_string(i)).has_value()) << i;
      EXPECT_EQ(*s.get("key-" + std::to_string(i)), "value-" + std::to_string(i));
    }
  }
}

TEST(Storage, TombstoneGarbageCollection) {
  TempDir dir;
  auto opts = base_options(dir.path);
  opts.tombstone_retention_ms = 50;
  Storage s(opts);
  uint64_t now = s.now_ms();
  s.apply("a", {"v", now - 2000, "A", false});
  s.apply("b", {"v", now - 2000, "A", false});
  s.apply("b", {"", now - 1000, "A", true});   // old tombstone -> collected
  s.apply("c", {"v", now, "A", false});
  s.apply("c", {"", now + 60000, "A", true});  // future tombstone -> kept
  s.run_gc();
  EXPECT_FALSE(s.get_raw("b").has_value());
  EXPECT_TRUE(s.get_raw("c").has_value());
  EXPECT_TRUE(s.get_raw("c")->tombstone);
  EXPECT_TRUE(s.get("a").has_value());
  EXPECT_EQ(s.live_keys(), 1u);
}

TEST(Storage, IntervalFsyncPolicyRecovers) {
  TempDir dir;
  auto opts = base_options(dir.path);
  opts.fsync_policy = "interval";
  opts.fsync_interval_ms = 5;
  {
    Storage s(opts);
    for (int i = 0; i < 50; i++) {
      s.apply("k" + std::to_string(i), {"v" + std::to_string(i), static_cast<uint64_t>(i + 1), "A", false});
    }
  }
  Storage s(opts);
  EXPECT_EQ(s.live_keys(), 50u);
  EXPECT_EQ(*s.get("k49"), "v49");
}

TEST(Storage, ValuesWithSpacesSurviveRecovery) {
  TempDir dir;
  auto opts = base_options(dir.path);
  {
    Storage s(opts);
    s.apply("greeting", {"hello world with spaces", 10, "A", false});
    s.apply("empty", {"", 11, "A", false});
  }
  Storage s(opts);
  EXPECT_EQ(*s.get("greeting"), "hello world with spaces");
  ASSERT_TRUE(s.get("empty").has_value());
  EXPECT_EQ(*s.get("empty"), "");
}

