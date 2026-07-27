// jobs/index.cpp
//
// Resource-usage experiment for the "build secondary index entries" data
// transformation. This job exercises mycelium::Augmenter in isolation -- no
// RocksDB / LSM machinery in the loop -- so that an external resource monitor
// (see the slack-meter project) can attribute CPU, disk-I/O, and RAM cost to
// the index-construction step itself.
//
// The job runs in two phases:
//
//   Phase 1 ("generate")
//     Identical to split.cpp's generate phase: produces synthetic protobuf
//     rows via CoreWorkload::NextSequenceKey() / BuildProtoRecord() and spills
//     them to flat data files on disk, rolling over once --file_size bytes are
//     reached.
//
//   Phase 2 ("index")
//     Reads all data files in --data_dir, parses each serialized data::ByteRow
//     via mycelium::ProtobufParser, passes the resulting ParsedRow through
//     mycelium::Augmenter::Transform (configured with one or more sets of
//     column positions, each producing one secondary-index CF), and writes the
//     resulting index-entry key-value pairs to per-index output files in
//     --out_dir.
//
//     Index entry key format (mirrors the live Augmenter):
//       field_val_0 %% field_val_1 %% ... $$$ KEY $$$ <primary_key>
//     using mycelium::kFieldSep and mycelium::kIndexKeySep.
//
//     The value written to disk is a ProtobufBytesRowEncoder serialization of
//     the index-entry ParsedRow (the selected field values). This mirrors what
//     the DB stores in the index column family.
//
//     Prints "throughput mean: X  stddev: 0" on completion so
//     probe_index.py can parse it with the same regex as probe_rocksdb.py.
//
// Run `--phase generate`, `--phase index`, or `--phase both` (default).
//
// --index-cols may be specified multiple times to define multiple independent
// indexes. Each value is a comma-separated list of (zero-based) column
// positions, e.g. "--index-cols 0,1 --index-cols 2" builds one composite
// index over columns 0+1 and one single-column index over column 2.
//
// On-disk record framing (shared with split.cpp, read by phase 2):
//
//   [u32 LE key_len][key bytes][u32 LE value_len][value bytes] ...
//
// repeated until EOF.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include <fcntl.h>
#include <unistd.h>
#include <cstring>

#include "data.pb.h"

#include "core/core_workload.h"
#include "core/properties.h"
#include "core/utils.h"

#include "mycelium/augmenter.h"
#include "mycelium/protobuf_encoder.h"
#include "mycelium/protobuf_parser.h"
#include "mycelium/transformer.h"

namespace fs = std::filesystem;

namespace {

// ---------------------------------------------------------------------------
// Command-line options
// ---------------------------------------------------------------------------
struct Options {
  std::string phase = "both";  // "generate" | "index" | "both"

  // Phase 1 ("generate") options.
  std::string spec_file;
  uint64_t    file_size = 64ull * 1024 * 1024;  // bytes per file before rollover

  // Phase 2 ("index") options.
  // Each element is one index definition: an ordered list of column positions.
  // Default: one index over column 0.
  std::vector<std::vector<int>> index_cols = {{0}};
  int  duration    = 600;   // seconds to run the index loop (0 = single pass)
  bool sync_output  = false;
  bool direct_reads = false;
  int  proc_id = 0;
  int  n_procs = 1;

  // Shared options.
  std::string data_dir    = "./index_job_data";
  std::string out_dir     = "./index_job_out";
  std::string file_prefix = "rows";
};

void Usage(const char *prog) {
  std::cerr
      << "Usage: " << prog << " [options]\n"
      << "\n"
      << "  --phase <generate|index|both>   Which phase(s) to run (default: both)\n"
      << "\n"
      << "  Phase 1 (\"generate\") options:\n"
      << "    -P <spec>                     Workload spec file (provides recordcount,\n"
      << "                                  fieldcount, fieldlength, keylength, ...).\n"
      << "                                  Required when running phase \"generate\".\n"
      << "    --file_size <bytes>           Target size per data file before rollover.\n"
      << "                                  (default: 67108864 = 64 MiB)\n"
      << "\n"
      << "  Phase 2 (\"index\") options:\n"
      << "    --index-cols <col[,col,...]>  Comma-separated zero-based column positions\n"
      << "                                  forming one secondary index. Repeat the flag\n"
      << "                                  to define additional independent indexes.\n"
      << "                                  (default: 0  -- single-column index on col 0)\n"
      << "    --duration <secs>             How long to run the index loop. Files are\n"
      << "                                  cycled repeatedly until the deadline. 0 =\n"
      << "                                  single pass. (default: 600)\n"
      << "    --sync-output                 Open output files with O_DSYNC so every\n"
      << "                                  write blocks until data reaches storage.\n"
      << "    --direct-reads                Open source files with O_DIRECT to bypass\n"
      << "                                  the OS page cache on reads.\n"
      << "    --proc_id <id>                Process index when running multiple index\n"
      << "                                  processes (default: 0)\n"
      << "    --n_procs <N>                 Total number of concurrent index processes\n"
      << "                                  (default: 1)\n"
      << "\n"
      << "  Shared options:\n"
      << "    --data_dir <dir>              Phase 1 writes here; phase 2 reads from here.\n"
      << "                                  (default: ./index_job_data)\n"
      << "    --out_dir <dir>               Phase 2 writes index output here.\n"
      << "                                  (default: ./index_job_out)\n"
      << "    --prefix <name>               Base name for data files. (default: \"rows\")\n";
}

// Parse a "1,2,3" string into a vector<int>.
std::vector<int> ParseColList(const std::string &s) {
  std::vector<int> result;
  std::stringstream ss(s);
  std::string token;
  while (std::getline(ss, token, ',')) {
    if (!token.empty())
      result.push_back(std::atoi(token.c_str()));
  }
  return result;
}

bool ParseArgs(int argc, char **argv, Options &o) {
  bool index_cols_set = false;

  auto next = [&](int &i, std::string *dst) -> bool {
    if (i + 1 >= argc) return false;
    *dst = argv[++i];
    return true;
  };

  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--phase") {
      if (!next(i, &o.phase)) return false;
    } else if (a == "-P" || a == "--spec") {
      if (!next(i, &o.spec_file)) return false;
    } else if (a == "--data_dir") {
      if (!next(i, &o.data_dir)) return false;
    } else if (a == "--out_dir") {
      if (!next(i, &o.out_dir)) return false;
    } else if (a == "--prefix") {
      if (!next(i, &o.file_prefix)) return false;
    } else if (a == "--file_size") {
      std::string v;
      if (!next(i, &v)) return false;
      o.file_size = std::strtoull(v.c_str(), nullptr, 10);
    } else if (a == "--index-cols") {
      std::string v;
      if (!next(i, &v)) return false;
      std::vector<int> cols = ParseColList(v);
      if (cols.empty()) {
        std::cerr << "--index-cols: no valid column indices in \"" << v << "\"\n";
        return false;
      }
      if (!index_cols_set) {
        // Replace the default on the first explicit --index-cols.
        o.index_cols.clear();
        index_cols_set = true;
      }
      o.index_cols.push_back(std::move(cols));
    } else if (a == "--duration") {
      std::string v;
      if (!next(i, &v)) return false;
      o.duration = std::atoi(v.c_str());
    } else if (a == "--sync-output") {
      o.sync_output = true;
    } else if (a == "--direct-reads") {
      o.direct_reads = true;
    } else if (a == "--proc_id" || a == "--proc-id") {
      std::string v;
      if (!next(i, &v)) return false;
      o.proc_id = std::atoi(v.c_str());
    } else if (a == "--n_procs" || a == "--n-procs") {
      std::string v;
      if (!next(i, &v)) return false;
      o.n_procs = std::atoi(v.c_str());
    } else if (a == "-h" || a == "--help") {
      return false;
    } else {
      std::cerr << "Unknown argument: " << a << "\n";
      return false;
    }
  }

  if (o.phase != "generate" && o.phase != "index" && o.phase != "both") {
    std::cerr << "--phase must be one of: generate, index, both\n";
    return false;
  }
  if ((o.phase == "generate" || o.phase == "both") && o.spec_file.empty()) {
    std::cerr << "Phase \"generate\" requires -P <workload spec>\n";
    return false;
  }
  if (o.file_size == 0) {
    std::cerr << "--file_size must be > 0\n";
    return false;
  }
  if (o.index_cols.empty()) {
    std::cerr << "--index-cols: at least one index must be defined\n";
    return false;
  }
  if (o.n_procs <= 0) {
    std::cerr << "--n_procs must be > 0\n";
    return false;
  }
  if (o.proc_id < 0 || o.proc_id >= o.n_procs) {
    std::cerr << "--proc_id must be >= 0 and < --n_procs\n";
    return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Length-delimited [key, value] record framing shared by both phases.
//
//   [u32 LE key_len][key bytes][u32 LE value_len][value bytes]
// ---------------------------------------------------------------------------

uint64_t WriteRecord(std::ofstream &out, const std::string &key, const std::string &value) {
  const uint32_t klen = static_cast<uint32_t>(key.size());
  const uint32_t vlen = static_cast<uint32_t>(value.size());
  out.write(reinterpret_cast<const char *>(&klen), sizeof(klen));
  out.write(key.data(), static_cast<std::streamsize>(key.size()));
  out.write(reinterpret_cast<const char *>(&vlen), sizeof(vlen));
  out.write(value.data(), static_cast<std::streamsize>(value.size()));
  return sizeof(klen) + key.size() + sizeof(vlen) + value.size();
}

uint64_t WriteRecordFd(int fd, const std::string &key, const std::string &value) {
  const uint32_t klen = static_cast<uint32_t>(key.size());
  const uint32_t vlen = static_cast<uint32_t>(value.size());
  ::write(fd, &klen, sizeof(klen));
  ::write(fd, key.data(), key.size());
  ::write(fd, &vlen, sizeof(vlen));
  ::write(fd, value.data(), value.size());
  return sizeof(klen) + key.size() + sizeof(vlen) + value.size();
}

// ---------------------------------------------------------------------------
// DirectReader: O_DIRECT source-file reader (see split.cpp for full notes).
// ---------------------------------------------------------------------------
struct DirectReader {
  static constexpr size_t kAlign   = 4096;
  static constexpr size_t kBufSize = 1024 * 1024;  // 1 MiB

  int    fd_      = -1;
  char  *buf_     = nullptr;
  size_t buf_end_ = 0;
  size_t buf_pos_ = 0;
  bool   eof_     = false;

  bool Open(const std::string &path) {
#ifdef O_DIRECT
    fd_ = ::open(path.c_str(), O_RDONLY | O_DIRECT);
#else
    fd_ = ::open(path.c_str(), O_RDONLY);
#endif
    if (fd_ < 0) return false;
    if (::posix_memalign(reinterpret_cast<void **>(&buf_), kAlign, kBufSize) != 0) {
      ::close(fd_); fd_ = -1; return false;
    }
    buf_end_ = buf_pos_ = 0;
    eof_ = false;
    return true;
  }

  void Close() {
    if (fd_ >= 0) { ::close(fd_); fd_ = -1; }
    if (buf_)    { free(buf_); buf_ = nullptr; }
    buf_end_ = buf_pos_ = 0;
    eof_ = false;
  }

  ~DirectReader() { Close(); }

  bool Read(char *dst, size_t n) {
    size_t done = 0;
    while (done < n) {
      if (buf_pos_ >= buf_end_) {
        if (eof_) return false;
        ssize_t got = ::read(fd_, buf_, kBufSize);
        if (got <= 0) { eof_ = true; return false; }
        buf_end_ = static_cast<size_t>(got);
        buf_pos_ = 0;
      }
      size_t take = std::min(buf_end_ - buf_pos_, n - done);
      std::memcpy(dst + done, buf_ + buf_pos_, take);
      buf_pos_ += take;
      done     += take;
    }
    return true;
  }
};

bool ReadRecordDirect(DirectReader &r, std::string &key, std::string &value) {
  uint32_t klen = 0;
  if (!r.Read(reinterpret_cast<char *>(&klen), sizeof(klen))) return false;
  key.resize(klen);
  if (klen > 0 && !r.Read(&key[0], klen)) return false;
  uint32_t vlen = 0;
  if (!r.Read(reinterpret_cast<char *>(&vlen), sizeof(vlen))) return false;
  value.resize(vlen);
  if (vlen > 0 && !r.Read(&value[0], vlen)) return false;
  return true;
}

bool ReadRecord(std::ifstream &in, std::string &key, std::string &value) {
  uint32_t klen = 0;
  if (!in.read(reinterpret_cast<char *>(&klen), sizeof(klen))) return false;
  key.resize(klen);
  if (klen > 0 && !in.read(&key[0], klen)) return false;
  uint32_t vlen = 0;
  if (!in.read(reinterpret_cast<char *>(&vlen), sizeof(vlen))) return false;
  value.resize(vlen);
  if (vlen > 0 && !in.read(&value[0], vlen)) return false;
  return true;
}

// ---------------------------------------------------------------------------
// Build the composite index key for one index entry ParsedRow.
//
// Key format:  field_val_0 %% field_val_1 %% ... $$$ KEY $$$ <primary_key>
//
// This mirrors what the Augmenter stores in the index column family.
// kFieldSep and kIndexKeySep are the constants from mycelium/augmenter.h.
// ---------------------------------------------------------------------------
std::string BuildIndexKey(const mycelium::ParsedRow &index_row,
                          std::string_view          primary_key) {
  std::string result;
  for (size_t i = 0; i < index_row.size(); ++i) {
    if (i > 0) result += mycelium::kFieldSep;
    result += index_row.at(i).value.ToString();
  }
  result += mycelium::kIndexKeySep;
  result.append(primary_key.data(), primary_key.size());
  return result;
}

// ---------------------------------------------------------------------------
// Phase 1: generate
// ---------------------------------------------------------------------------
int RunGeneratePhase(const Options &opt) {
  utils::Properties props;
  {
    std::ifstream spec(opt.spec_file);
    if (!spec.is_open()) {
      std::cerr << "[generate] cannot open workload spec: " << opt.spec_file << "\n";
      return 1;
    }
    try {
      props.Load(spec);
    } catch (const std::string &msg) {
      std::cerr << "[generate] " << msg << "\n";
      return 1;
    }
  }

  props.SetProperty("inputdataformat", "protobuf");
  if (props.GetProperty(ycsbc::CoreWorkload::TOTAL_RECORD_COUNT_PROPERTY, "").empty()) {
    props.SetProperty(ycsbc::CoreWorkload::TOTAL_RECORD_COUNT_PROPERTY,
                      props.GetProperty(ycsbc::CoreWorkload::RECORD_COUNT_PROPERTY, "1000"));
  }

  ycsbc::CoreWorkload wl;
  wl.Init(props);

  const uint64_t record_count = std::strtoull(
      props.GetProperty(ycsbc::CoreWorkload::RECORD_COUNT_PROPERTY, "1000").c_str(), nullptr, 10);

  std::error_code ec;
  fs::create_directories(opt.data_dir, ec);
  if (ec) {
    std::cerr << "[generate] cannot create data dir " << opt.data_dir << ": " << ec.message() << "\n";
    return 1;
  }

  int      file_index    = 0;
  uint64_t bytes_in_file = 0;
  uint64_t files_written = 0;
  uint64_t rows_written  = 0;

  std::ofstream out;
  auto open_next_file = [&]() -> bool {
    if (out.is_open()) out.close();
    const std::string path =
        opt.data_dir + "/" + opt.file_prefix + "." + std::to_string(file_index++) + ".dat";
    out.open(path, std::ios::binary | std::ios::trunc);
    bytes_in_file = 0;
    if (!out) {
      std::cerr << "[generate] cannot open output file: " << path << "\n";
      return false;
    }
    ++files_written;
    std::cout << "[generate] writing -> " << path << "\n";
    return true;
  };

  if (!open_next_file()) return 1;

  const auto t0 = std::chrono::steady_clock::now();

  for (uint64_t i = 0; i < record_count; ++i) {
    const std::string key = wl.NextSequenceKey();
    data::ByteRow row;
    wl.BuildProtoRecord(row);
    std::string serialized;
    row.SerializeToString(&serialized);

    bytes_in_file += WriteRecord(out, key, serialized);
    ++rows_written;

    if (bytes_in_file >= opt.file_size && i + 1 < record_count) {
      if (!open_next_file()) return 1;
    }
  }
  out.close();

  const auto   t1  = std::chrono::steady_clock::now();
  const double sec = std::chrono::duration<double>(t1 - t0).count();
  std::cout << "[generate] done: " << rows_written << " row(s) across " << files_written
            << " file(s) in " << opt.data_dir << " (" << sec << "s, "
            << (sec > 0 ? static_cast<double>(rows_written) / sec : 0.0) << " rows/s)\n";
  return 0;
}

// ---------------------------------------------------------------------------
// Phase 2: index
// ---------------------------------------------------------------------------
int RunIndexPhase(const Options &opt) {
  // Discover input data files.
  std::vector<fs::path> input_files;
  std::error_code ec;
  for (const auto &entry : fs::directory_iterator(opt.data_dir, ec)) {
    if (!entry.is_regular_file()) continue;
    const std::string name = entry.path().filename().string();
    if (entry.path().extension() == ".dat" && name.rfind(opt.file_prefix + ".", 0) == 0)
      input_files.push_back(entry.path());
  }
  if (ec) {
    std::cerr << "[index] cannot read data dir " << opt.data_dir << ": " << ec.message() << "\n";
    return 1;
  }
  if (input_files.empty()) {
    std::cerr << "[index] no \"" << opt.file_prefix << ".*.dat\" files found in "
              << opt.data_dir << " -- run phase \"generate\" first\n";
    return 1;
  }
  std::sort(input_files.begin(), input_files.end());

  // Partition files across concurrent index processes.
  {
    std::vector<fs::path> my_files;
    for (size_t i = 0; i < input_files.size(); ++i) {
      if (static_cast<int>(i % opt.n_procs) == opt.proc_id)
        my_files.push_back(input_files[i]);
    }
    input_files = std::move(my_files);
  }

  if (input_files.empty()) {
    std::cout << "[index] proc " << opt.proc_id << "/" << opt.n_procs
              << " has no input files to process. Exiting.\n";
    return 0;
  }

  // Remove stale output files from a previous run.
  if (fs::exists(opt.out_dir)) {
    for (const auto &entry : fs::directory_iterator(opt.out_dir, ec)) {
      if (!entry.is_regular_file()) continue;
      const std::string name = entry.path().filename().string();
      if (entry.path().extension() == ".dat" &&
          name.rfind(opt.file_prefix, 0) == 0 &&
          name.find(".idx") != std::string::npos) {
        fs::remove(entry.path(), ec);
        if (ec)
          std::cerr << "[index] warning: could not remove " << entry.path()
                    << ": " << ec.message() << "\n";
      }
    }
  }
  fs::create_directories(opt.out_dir, ec);
  if (ec) {
    std::cerr << "[index] cannot create out dir " << opt.out_dir << ": " << ec.message() << "\n";
    return 1;
  }

  const size_t n_indexes = opt.index_cols.size();

  // Build parser + augmenter. Encoders are one per index.
  mycelium::ProtobufParser parser(std::make_unique<data::ByteRow>());
  mycelium::Augmenter      augmenter(opt.index_cols);

  // One encoder per index: number of columns in that index.
  std::vector<std::unique_ptr<mycelium::ProtobufBytesRowEncoder>> encoders;
  encoders.reserve(n_indexes);
  for (size_t idx = 0; idx < n_indexes; ++idx) {
    encoders.push_back(
        std::make_unique<mycelium::ProtobufBytesRowEncoder>(opt.index_cols[idx].size()));
  }

  // Log the index configuration.
  for (size_t idx = 0; idx < n_indexes; ++idx) {
    std::cout << "[index] index " << idx << ": cols [";
    for (size_t c = 0; c < opt.index_cols[idx].size(); ++c) {
      if (c) std::cout << ",";
      std::cout << opt.index_cols[idx][c];
    }
    std::cout << "]\n";
  }

  uint64_t rows_processed = 0;
  uint64_t rows_failed    = 0;
  uint64_t passes         = 0;

  const auto t0       = std::chrono::steady_clock::now();
  const bool timed    = (opt.duration > 0);
  const auto deadline = t0 + std::chrono::seconds(opt.duration);

  while (true) {
    ++passes;
    bool hit_deadline = false;

    for (const auto &fpath : input_files) {
      if (timed && std::chrono::steady_clock::now() >= deadline) {
        hit_deadline = true;
        break;
      }

      const std::string stem = fpath.stem().string();

      // Open one output file per index (buffered or O_DSYNC).
      std::vector<std::ofstream> idx_streams(n_indexes);
      std::vector<int>           idx_fds(n_indexes, -1);

      bool open_ok = true;
      for (size_t idx = 0; idx < n_indexes; ++idx) {
        const std::string outpath =
            opt.out_dir + "/" + stem + ".idx" + std::to_string(idx) + ".dat";
        if (opt.sync_output) {
          idx_fds[idx] = ::open(outpath.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_DSYNC, 0644);
          if (idx_fds[idx] < 0) {
            std::cerr << "[index] cannot open output (O_DSYNC): " << outpath << "\n";
            open_ok = false;
            break;
          }
        } else {
          idx_streams[idx].open(outpath, std::ios::binary | std::ios::trunc);
          if (!idx_streams[idx]) {
            std::cerr << "[index] cannot open output: " << outpath << "\n";
            open_ok = false;
            break;
          }
        }
      }

      auto close_outputs = [&]() {
        for (auto &s : idx_streams) { if (s.is_open()) s.close(); }
        for (int fd : idx_fds) { if (fd >= 0) ::close(fd); }
        std::fill(idx_fds.begin(), idx_fds.end(), -1);
      };

      if (!open_ok) { close_outputs(); continue; }

      // process_record: parse → augment → encode → write index entries.
      auto process_record = [&](const std::string &key, const std::string &value) -> bool {
        mycelium::Result<mycelium::ParsedRow> parsed = parser.Parse(value);
        if (!parsed.ok()) { ++rows_failed; return true; }

        // Augmenter::Transform returns one ParsedRow per configured index,
        // each containing only the fields selected for that index. The index
        // entry key is built by concatenating those field values.
        const std::vector<mycelium::ParsedRow> index_rows =
            augmenter.Transform(key, *parsed);

        for (size_t idx = 0; idx < index_rows.size() && idx < n_indexes; ++idx) {
          const mycelium::ParsedRow &index_row = index_rows[idx];

          const std::string index_key = BuildIndexKey(index_row, key);

          for (const mycelium::ByteBuffer &buf : encoders[idx]->Serialize(index_row)) {
            const std::string index_value(buf.begin(), buf.end());
            if (opt.sync_output)
              WriteRecordFd(idx_fds[idx], index_key, index_value);
            else
              WriteRecord(idx_streams[idx], index_key, index_value);
          }
        }
        ++rows_processed;
        return true;
      };

      bool ok = true;
      std::string key, value;
      if (opt.direct_reads) {
        DirectReader dr;
        if (!dr.Open(fpath.string())) {
          std::cerr << "[index] cannot open (O_DIRECT) " << fpath << "\n";
          close_outputs();
          continue;
        }
        while (ReadRecordDirect(dr, key, value)) {
          if (!process_record(key, value)) { ok = false; break; }
        }
      } else {
        std::ifstream in(fpath, std::ios::binary);
        if (!in) {
          std::cerr << "[index] cannot open " << fpath << "\n";
          close_outputs();
          continue;
        }
        while (ReadRecord(in, key, value)) {
          if (!process_record(key, value)) { ok = false; break; }
        }
      }

      close_outputs();
      if (!ok) return 1;
    }

    if (!timed || hit_deadline) break;
  }

  const auto   t1           = std::chrono::steady_clock::now();
  const double sec          = std::chrono::duration<double>(t1 - t0).count();
  const double rows_per_sec = sec > 0.0 ? static_cast<double>(rows_processed) / sec : 0.0;

  std::cout << "throughput mean: " << rows_per_sec << "  stddev: 0\n";
  std::cout << "[index] elapsed: " << sec << "s\n";
  std::cout << "[index] done: " << rows_processed << " row(s) indexed, " << rows_failed
            << " failed to parse, " << passes << " pass(es) over " << input_files.size()
            << " input file(s) in " << opt.out_dir << " (" << sec << "s, "
            << rows_per_sec << " rows/s)\n";

  return (rows_processed == 0 && rows_failed > 0) ? 1 : 0;
}

}  // namespace

int main(int argc, char **argv) {
  Options opt;
  if (!ParseArgs(argc, argv, opt)) {
    Usage(argv[0]);
    return 1;
  }

  if (opt.phase == "generate" || opt.phase == "both") {
    if (int rc = RunGeneratePhase(opt)) return rc;
  }
  if (opt.phase == "index" || opt.phase == "both") {
    if (int rc = RunIndexPhase(opt)) return rc;
  }
  return 0;
}
