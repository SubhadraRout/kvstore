#include "storage.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "crc32.h"
#include "hash.h"

namespace fs = std::filesystem;

namespace {

constexpr char kSnapMagic[8] = {'K', 'V', 'S', 'N', 'A', 'P', '0', '1'};
constexpr uint8_t kOpPut = 1;
constexpr uint8_t kOpDelete = 2;
constexpr uint64_t kMaxWalRecord = 128ULL * 1024 * 1024;

uint64_t wall_now_ms() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

void put_u32(std::string& out, uint32_t v) {
  for (int i = 0; i < 4; i++) out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}

void put_u64(std::string& out, uint64_t v) {
  for (int i = 0; i < 8; i++) out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
}

void put_u8(std::string& out, uint8_t v) { out.push_back(static_cast<char>(v)); }

void put_str(std::string& out, const std::string& s) {
  put_u32(out, static_cast<uint32_t>(s.size()));
  out.append(s);
}

bool read_u32(const std::string& in, size_t& off, uint32_t& v) {
  if (off + 4 > in.size()) return false;
  v = 0;
  for (int i = 0; i < 4; i++) v |= static_cast<uint32_t>(static_cast<uint8_t>(in[off + i])) << (8 * i);
  off += 4;
  return true;
}

bool read_u64(const std::string& in, size_t& off, uint64_t& v) {
  if (off + 8 > in.size()) return false;
  v = 0;
  for (int i = 0; i < 8; i++) v |= static_cast<uint64_t>(static_cast<uint8_t>(in[off + i])) << (8 * i);
  off += 8;
  return true;
}

void put_u32_at(std::string& out, size_t pos, uint32_t v) {
  for (int i = 0; i < 4; i++) out[pos + i] = static_cast<char>((v >> (8 * i)) & 0xFF);
}

bool write_full(int fd, const char* data, size_t len) {
  size_t done = 0;
  while (done < len) {
    ssize_t n = ::write(fd, data + done, len - done);
    if (n > 0) {
      done += static_cast<size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

bool pread_full(int fd, char* data, size_t len, off_t off) {
  size_t done = 0;
  while (done < len) {
    ssize_t n = ::pread(fd, data + done, len - done, off + static_cast<off_t>(done));
    if (n > 0) {
      done += static_cast<size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

void fsync_dir(const std::string& dir) {
  int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
  if (dfd >= 0) {
    ::fsync(dfd);
    ::close(dfd);
  }
}

}  // namespace

bool version_newer(const Entry& a, const Entry& b) {
  if (a.timestamp != b.timestamp) return a.timestamp > b.timestamp;
  return a.node_id > b.node_id;
}

bool version_equal(const Entry& a, const Entry& b) {
  return a.timestamp == b.timestamp && a.node_id == b.node_id;
}

Storage::Storage(const StorageOptions& opts) : opts_(opts) {
  fs::create_directories(opts_.data_dir);
  wal_path_ = (fs::path(opts_.data_dir) / "wal.log").string();
  snap_path_ = (fs::path(opts_.data_dir) / "snapshot.dat").string();
  tmp_snap_path_ = (fs::path(opts_.data_dir) / "snapshot.tmp").string();

  recover();

  fsync_thread_ = std::thread([this] { fsync_loop(); });
  gc_thread_ = std::thread([this] { gc_loop(); });
}

Storage::~Storage() {
  stop_.store(true);
  stop_cv_.notify_all();
  if (fsync_thread_.joinable()) fsync_thread_.join();
  if (gc_thread_.joinable()) gc_thread_.join();
  {
    std::lock_guard<std::mutex> wl(wal_mu_);
    if (wal_fd_ >= 0) {
      ::fsync(wal_fd_);
      ::close(wal_fd_);
      wal_fd_ = -1;
    }
  }
}

uint64_t Storage::now_ms() const { return wall_now_ms(); }

void Storage::observe_timestamp(uint64_t ts) {
  uint64_t cur = max_ts_.load();
  while (ts > cur && !max_ts_.compare_exchange_weak(cur, ts)) {
  }
}

size_t Storage::stripe_index(const std::string& key) const {
  return static_cast<size_t>(hash_string(key) % kStripes);
}

bool Storage::wait_for_stop(int ms) {
  std::unique_lock<std::mutex> lk(stop_mu_);
  return stop_cv_.wait_for(lk, std::chrono::milliseconds(ms), [this] { return stop_.load(); });
}

void Storage::recover() {
  // Remove a leftover snapshot temp file from an interrupted snapshot.
  std::error_code ec;
  fs::remove(tmp_snap_path_, ec);

  load_snapshot();
  replay_wal();
}

void Storage::load_snapshot() {
  if (!fs::exists(snap_path_)) return;
  std::string buf;
  {
    std::ifstream in(snap_path_, std::ios::binary);
    if (!in) throw std::runtime_error("Storage: cannot read snapshot " + snap_path_);
    buf.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
  }
  if (buf.size() < 16 || std::memcmp(buf.data(), kSnapMagic, 8) != 0) {
    throw std::runtime_error("Storage: corrupt snapshot header in " + snap_path_);
  }
  size_t off = 8;
  uint64_t count = 0;
  if (!read_u64(buf, off, count)) throw std::runtime_error("Storage: corrupt snapshot");
  for (uint64_t i = 0; i < count; i++) {
    uint32_t klen = 0, vlen = 0, nidlen = 0;
    uint64_t ts = 0;
    if (!read_u32(buf, off, klen) || off + klen > buf.size()) throw std::runtime_error("Storage: corrupt snapshot key");
    std::string key = buf.substr(off, klen);
    off += klen;
    if (!read_u32(buf, off, vlen) || off + vlen > buf.size()) throw std::runtime_error("Storage: corrupt snapshot value");
    std::string value = buf.substr(off, vlen);
    off += vlen;
    if (!read_u64(buf, off, ts)) throw std::runtime_error("Storage: corrupt snapshot ts");
    if (!read_u32(buf, off, nidlen) || off + nidlen > buf.size()) throw std::runtime_error("Storage: corrupt snapshot node");
    std::string nid = buf.substr(off, nidlen);
    off += nidlen;
    if (off + 1 > buf.size()) throw std::runtime_error("Storage: corrupt snapshot tombstone flag");
    bool tomb = static_cast<uint8_t>(buf[off++]) != 0;

    Entry e;
    e.value = std::move(value);
    e.timestamp = ts;
    e.node_id = std::move(nid);
    e.tombstone = tomb;
    observe_timestamp(ts);
    auto& stripe = stripes_[stripe_index(key)];
    stripe.map[key] = e;
    if (!tomb) live_keys_++;
    stats_.snapshot_entries++;
  }
}

void Storage::replay_wal() {
  wal_fd_ = ::open(wal_path_.c_str(), O_RDWR | O_CREAT, 0644);
  if (wal_fd_ < 0) {
    throw std::runtime_error("Storage: cannot open WAL " + wal_path_ + ": " + std::strerror(errno));
  }
  struct stat st {};
  if (::fstat(wal_fd_, &st) != 0) {
    throw std::runtime_error("Storage: fstat WAL failed");
  }
  const uint64_t size = static_cast<uint64_t>(st.st_size);
  uint64_t offset = 0;
  uint64_t valid_offset = 0;

  while (offset + 8 <= size) {
    char header[8];
    if (!pread_full(wal_fd_, header, 8, static_cast<off_t>(offset))) break;
    uint32_t crc = 0, len = 0;
    for (int i = 0; i < 4; i++) crc |= static_cast<uint32_t>(static_cast<uint8_t>(header[i])) << (8 * i);
    for (int i = 0; i < 4; i++) len |= static_cast<uint32_t>(static_cast<uint8_t>(header[4 + i])) << (8 * i);
    if (len > kMaxWalRecord || offset + 8 + len > size) break;  // torn record

    std::string payload(len, '\0');
    if (len > 0 && !pread_full(wal_fd_, payload.data(), len, static_cast<off_t>(offset + 8))) break;
    if (crc32(payload.data(), payload.size()) != crc) break;  // checksum mismatch

    // Parse payload: op, ts, node_id, key, value.
    size_t off = 0;
    if (off >= payload.size()) break;
    uint8_t op = static_cast<uint8_t>(payload[off++]);
    uint64_t ts = 0;
    uint32_t nidlen = 0, klen = 0, vlen = 0;
    if ((op != kOpPut && op != kOpDelete) || !read_u64(payload, off, ts)) break;
    if (!read_u32(payload, off, nidlen) || off + nidlen > payload.size()) break;
    std::string nid = payload.substr(off, nidlen);
    off += nidlen;
    if (!read_u32(payload, off, klen) || off + klen > payload.size()) break;
    std::string key = payload.substr(off, klen);
    off += klen;
    if (!read_u32(payload, off, vlen) || off + vlen != payload.size()) break;
    std::string value = payload.substr(off, vlen);

    Entry e;
    e.value = (op == kOpPut) ? std::move(value) : std::string();
    e.timestamp = ts;
    e.node_id = std::move(nid);
    e.tombstone = (op == kOpDelete);
    observe_timestamp(ts);

    // Only apply records from the snapshot on (WAL is ordered, but versions
    // may still be stale if writes arrived out of order).
    auto& stripe = stripes_[stripe_index(key)];
    auto it = stripe.map.find(key);
    if (it == stripe.map.end() || version_newer(e, it->second)) {
      bool existed_live = (it != stripe.map.end() && !it->second.tombstone);
      if (it == stripe.map.end()) stripe.map.emplace(key, e);
      else it->second = e;
      if (existed_live && e.tombstone) live_keys_--;
      else if (!existed_live && !e.tombstone) live_keys_++;
    }

    offset += 8 + len;
    valid_offset = offset;
    stats_.wal_records++;
  }

  if (valid_offset < size) {
    stats_.truncated_bytes = size - valid_offset;
    if (::ftruncate(wal_fd_, static_cast<off_t>(valid_offset)) != 0) {
      throw std::runtime_error("Storage: failed to truncate torn WAL tail");
    }
    ::fsync(wal_fd_);
  }
  if (::lseek(wal_fd_, static_cast<off_t>(valid_offset), SEEK_SET) < 0) {
    throw std::runtime_error("Storage: failed to seek WAL");
  }
  wal_bytes_.store(valid_offset);
  last_synced_wal_bytes_ = 0;
}

void Storage::append_wal_locked(const std::string& key, const Entry& e) {
  std::string payload;
  payload.reserve(1 + 8 + 4 + e.node_id.size() + 4 + key.size() + 4 + e.value.size());
  put_u8(payload, e.tombstone ? kOpDelete : kOpPut);
  put_u64(payload, e.timestamp);
  put_str(payload, e.node_id);
  put_str(payload, key);
  put_str(payload, e.tombstone ? std::string() : e.value);

  std::string record;
  record.reserve(8 + payload.size());
  put_u32(record, 0);  // crc placeholder
  put_u32(record, static_cast<uint32_t>(payload.size()));
  record.append(payload);
  put_u32_at(record, 0, crc32(payload.data(), payload.size()));

  if (!write_full(wal_fd_, record.data(), record.size())) {
    throw std::runtime_error("Storage: WAL write failed: " + std::string(std::strerror(errno)));
  }
  wal_bytes_.fetch_add(record.size());
}

void Storage::fsync_wal_locked() {
  if (wal_fd_ < 0) return;
  if (::fsync(wal_fd_) != 0) {
    throw std::runtime_error("Storage: fsync WAL failed: " + std::string(std::strerror(errno)));
  }
  last_synced_wal_bytes_ = wal_bytes_.load();
}

bool Storage::apply(const std::string& key, const Entry& e) {
  observe_timestamp(e.timestamp);
  auto& stripe = stripes_[stripe_index(key)];
  bool trigger_snapshot = false;
  {
    std::lock_guard<std::mutex> lk(stripe.mu);
    auto it = stripe.map.find(key);
    if (it != stripe.map.end() && !version_newer(e, it->second)) {
      return false;
    }
    bool existed_live = (it != stripe.map.end() && !it->second.tombstone);

    // WAL first (and fsync per policy), then apply to memory.
    {
      std::lock_guard<std::mutex> wl(wal_mu_);
      append_wal_locked(key, e);
      if (opts_.fsync_policy == "each") fsync_wal_locked();
    }

    if (it == stripe.map.end()) {
      stripe.map.emplace(key, e);
    } else {
      it->second = e;
    }
    if (existed_live && e.tombstone) {
      live_keys_.fetch_sub(1);
    } else if (!existed_live && !e.tombstone) {
      live_keys_.fetch_add(1);
    }
    trigger_snapshot = wal_bytes_.load() >= opts_.snapshot_wal_bytes;
  }
  if (trigger_snapshot) maybe_trigger_snapshot();
  return true;
}

std::optional<Entry> Storage::get_raw(const std::string& key) const {
  const auto& stripe = stripes_[stripe_index(key)];
  std::lock_guard<std::mutex> lk(stripe.mu);
  auto it = stripe.map.find(key);
  if (it == stripe.map.end()) return std::nullopt;
  return it->second;
}

std::optional<std::string> Storage::get(const std::string& key) const {
  auto e = get_raw(key);
  if (!e || e->tombstone) return std::nullopt;
  return e->value;
}

void Storage::flush() {
  std::lock_guard<std::mutex> wl(wal_mu_);
  fsync_wal_locked();
}

void Storage::maybe_trigger_snapshot() {
  bool expected = false;
  if (!snapshotting_.compare_exchange_strong(expected, true)) return;
  try {
    do_snapshot_locked();
  } catch (...) {
    snapshotting_.store(false);
    throw;
  }
  snapshotting_.store(false);
}

void Storage::take_snapshot() {
  std::lock_guard<std::mutex> snap_lk(snap_mu_);
  do_snapshot_locked();
}

// Locks all stripes (ascending) and the WAL mutex, writes a full snapshot
// atomically (tmp file + fsync + rename + dir fsync), then truncates the WAL.
// Holding the locks blocks writes while the snapshot is written. Callers hold
// snap_mu_ or the snapshotting_ flag.
void Storage::do_snapshot_locked() {
  for (auto& s : stripes_) s.mu.lock();

  try {
    std::lock_guard<std::mutex> wl(wal_mu_);

    std::string buf;
    size_t total = 0;
    for (const auto& s : stripes_) total += s.map.size();
    buf.reserve(16 + total * 64);
    buf.append(kSnapMagic, 8);
    put_u64(buf, static_cast<uint64_t>(total));
    for (const auto& s : stripes_) {
      for (const auto& kv : s.map) {
        const Entry& e = kv.second;
        put_str(buf, kv.first);
        put_str(buf, e.value);
        put_u64(buf, e.timestamp);
        put_str(buf, e.node_id);
        put_u8(buf, e.tombstone ? 1 : 0);
      }
    }

    int fd = ::open(tmp_snap_path_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
      throw std::runtime_error("Storage: cannot create snapshot: " + std::string(std::strerror(errno)));
    }
    bool ok = write_full(fd, buf.data(), buf.size()) && ::fsync(fd) == 0;
    ::close(fd);
    if (!ok) throw std::runtime_error("Storage: failed writing snapshot");
    if (::rename(tmp_snap_path_.c_str(), snap_path_.c_str()) != 0) {
      throw std::runtime_error("Storage: failed renaming snapshot: " + std::string(std::strerror(errno)));
    }
    fsync_dir(opts_.data_dir);

    // WAL contents are now part of the snapshot: truncate it.
    if (::ftruncate(wal_fd_, 0) != 0 || ::lseek(wal_fd_, 0, SEEK_SET) < 0) {
      throw std::runtime_error("Storage: failed truncating WAL after snapshot");
    }
    ::fsync(wal_fd_);
    wal_bytes_.store(0);
    last_synced_wal_bytes_ = 0;
  } catch (...) {
    for (size_t i = kStripes; i-- > 0;) stripes_[i].mu.unlock();
    throw;
  }

  for (size_t i = kStripes; i-- > 0;) stripes_[i].mu.unlock();
}

void Storage::run_gc() {
  uint64_t now = wall_now_ms();
  uint64_t retention = opts_.tombstone_retention_ms;
  for (auto& s : stripes_) {
    std::lock_guard<std::mutex> lk(s.mu);
    for (auto it = s.map.begin(); it != s.map.end();) {
      if (it->second.tombstone && now > it->second.timestamp &&
          now - it->second.timestamp >= retention) {
        it = s.map.erase(it);
      } else {
        ++it;
      }
    }
  }
}

void Storage::fsync_loop() {
  if (opts_.fsync_policy != "interval") return;
  int interval = std::max(1, opts_.fsync_interval_ms);
  while (!stop_.load()) {
    if (wait_for_stop(interval)) break;
    std::lock_guard<std::mutex> wl(wal_mu_);
    if (wal_fd_ >= 0 && wal_bytes_.load() != last_synced_wal_bytes_) {
      ::fsync(wal_fd_);
      last_synced_wal_bytes_ = wal_bytes_.load();
    }
  }
}

void Storage::gc_loop() {
  uint64_t retention = opts_.tombstone_retention_ms;
  int interval = 1000;
  if (retention / 2 < static_cast<uint64_t>(interval)) {
    interval = static_cast<int>(std::max<uint64_t>(retention / 2, 100));
  }
  if (interval > 60000) interval = 60000;
  while (!stop_.load()) {
    if (wait_for_stop(interval)) break;
    run_gc();
  }
}
