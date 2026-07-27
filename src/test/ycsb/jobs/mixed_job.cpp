// jobs/mixed_job.cpp
//
// Resource-usage experiment that exercises all three Mycelium data
// transformations in a single pass over the input data:
//
//   split   → mycelium::Distributor   (split columns into groups)
//   convert → mycelium::Converter     (re-encode each group in target format)
//   index   → mycelium::Augmenter     (build secondary-index entries)
//
// This is a more realistic workload than the three isolation jobs (split_job,
// convert_job, index_job) because Mycelium pipelines these transformations
// together during compaction: a single input row fans out to N split-and-
// converted column-group outputs AND M index-entry outputs simultaneously.
//
// The job runs in two phases:
//
//   Phase 1 ("generate")
//     Identical to split.cpp's generate phase: produces synthetic protobuf
//     rows via CoreWorkload::NextSequenceKey() / BuildProtoRecord() and spills
//     them to flat data files on disk, rolling over once --file_size bytes are
//     reached.
//
//   Phase 2 ("mixed")
//     Reads all data files in --data_dir.  For each record:
//
//       1. Parse the serialized data::ByteRow into a ParsedRow via
//          mycelium::ProtobufParser.
//
//       2. SPLIT + CONVERT: pass the ParsedRow through mycelium::Distributor
//          (same round-robin column-group assignment as split_job), then apply
//          mycelium::Converter::Transform to each column-group row and
//          re-encode with the target encoder:
//            --to json  → mycelium::JsonEncoder  (one .json file per group)
//            --to csv   → mycelium::CsvEncoder   (one .csv file per group)
//          Output files: <stem>.group<N>.<ext>
//
//       3. INDEX: pass the original ParsedRow through mycelium::Augmenter
//          (configured with --index-cols) and encode each index-entry row
//          with mycelium::ProtobufBytesRowEncoder.
//          Output files: <stem>.idx<M>.dat
//
//     Prints "throughput mean: X  stddev: 0" on completion so
//     probe_mixed.py can parse it with the same regex as the other probe
//     scripts.
//
// Run `--phase generate`, `--phase mixed`, or `--phase both` (default).
//
// On-disk record framing (shared with all other jobs):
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
#include "mycelium/converter.h"
#include "mycelium/csv_encoder.h"
#include "mycelium/distributor.h"
#include "mycelium/json_encoder.h"
#include "mycelium/protobuf_encoder.h"
#include "mycelium/protobuf_parser.h"
#include "mycelium/transformer.h"

namespace fs = std::filesystem;

namespace {

// ---------------------------------------------------------------------------
// Command-line options
// ---------------------------------------------------------------------------
struct Options {
  std::string phase = "both";  // "generate" | "mixed" | "both"

  // Phase 1 ("generate") options.
  std::string spec_file;
  uint64_t    file_size = 64ull * 1024 * 1024;

  // Phase 2 ("mixed") split+convert options.
  int         groups    = 2;       // column groups for Distributor
  std::string to_format = "json";  // "json" | "csv"  (encoder for converted groups)

  // Phase 2 ("mixed") index options.
  std::vector<std::vector<int>> index_cols = {{0}};  // default: one index on col 0

  // Phase 2 shared controls.
  int  duration    = 600;
  bool sync_output  = false;
  bool direct_reads = false;
  int  proc_id = 0;
  int  n_procs = 1;

  // Shared I/O paths.
  std::string data_dir    = "./mixed_job_data";
  std::string out_dir     = "./mixed_job_out";
  std::string file_prefix = "rows";
};

void Usage(const char *prog) {
  std::cerr
      << "Usage: " << prog << " [options]\n"
      << "\n"
      << "  --phase <generate|mixed|both>   Which phase(s) to run (default: both)\n"
      << "\n"
      << "  Phase 1 (\"generate\") options:\n"
      << "    -P <spec>                     Workload spec file. Required for generate.\n"
      << "    --file_size <bytes>           Target size per data file. (default: 64 MiB)\n"
      << "\n"
      << "  Phase 2 (\"mixed\") split+convert options:\n"
      << "    --groups <N>                  Number of column groups (Distributor).\n"
      << "                                  (default: 2)\n"
      << "    --to <json|csv>               Output encoder for converted column groups.\n"
      << "                                  (default: json)\n"
      << "\n"
      << "  Phase 2 (\"mixed\") index options:\n"
      << "    --index-cols <col[,col,...]>  Comma-separated column positions for one\n"
      << "                                  secondary index. Repeat for multiple indexes.\n"
      << "                                  (default: 0)\n"
      << "\n"
      << "  Phase 2 shared controls:\n"
      << "    --duration <secs>             How long to run the mixed loop. 0 = single\n"
      << "                                  pass. (default: 600)\n"
      << "    --sync-output                 Open output files with O_DSYNC.\n"
      << "    --direct-reads                Open source files with O_DIRECT.\n"
      << "    --proc_id <id>                Process index (default: 0)\n"
      << "    --n_procs <N>                 Total concurrent processes (default: 1)\n"
      << "\n"
      << "  Shared options:\n"
      << "    --data_dir <dir>              Phase 1 writes / phase 2 reads. "
                                           "(default: ./mixed_job_data)\n"
      << "    --out_dir <dir>               Phase 2 writes output here. "
                                           "(default: ./mixed_job_out)\n"
      << "    --prefix <name>               Base name for data files. (default: \"rows\")\n";
}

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
    } else if (a == "--groups") {
      std::string v;
      if (!next(i, &v)) return false;
      o.groups = std::atoi(v.c_str());
    } else if (a == "--to") {
      if (!next(i, &o.to_format)) return false;
    } else if (a == "--index-cols") {
      std::string v;
      if (!next(i, &v)) return false;
      std::vector<int> cols = ParseColList(v);
      if (cols.empty()) {
        std::cerr << "--index-cols: no valid column indices in \"" << v << "\"\n";
        return false;
      }
      if (!index_cols_set) {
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

  if (o.phase != "generate" && o.phase != "mixed" && o.phase != "both") {
    std::cerr << "--phase must be one of: generate, mixed, both\n";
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
  if (o.groups <= 0) {
    std::cerr << "--groups must be > 0\n";
    return false;
  }
  if (o.to_format != "json" && o.to_format != "csv") {
    std::cerr << "--to must be one of: json, csv\n";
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
// Length-delimited [key, value] record framing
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
  static constexpr size_t kBufSize = 1024 * 1024;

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
// Column-group assignment: same round-robin as split_job.
// e.g. field_count=5, num_groups=2 → {{0,2,4},{1,3}}.
// ---------------------------------------------------------------------------
std::vector<std::vector<int>> ComputeColumnGroups(int field_count, int num_groups) {
  std::vector<std::vector<int>> groups;
  if (field_count <= 0) return groups;
  num_groups = std::min(num_groups, field_count);
  groups.resize(static_cast<size_t>(num_groups));
  for (int col = 0; col < field_count; ++col)
    groups[static_cast<size_t>(col % num_groups)].push_back(col);
  return groups;
}

// ---------------------------------------------------------------------------
// Build the composite index key for one index-entry ParsedRow.
// Key format: field_val_0 %% ... $$$ KEY $$$ <primary_key>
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
// Output-file handle: owns either a buffered ofstream or an O_DSYNC fd.
// ---------------------------------------------------------------------------
struct OutFile {
  std::ofstream stream;
  int           fd = -1;

  OutFile()                            = default;
  OutFile(OutFile &&)            = default;
  OutFile &operator=(OutFile &&) = default;

  bool Open(const std::string &path, bool sync) {
    if (sync) {
      fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_DSYNC, 0644);
      return fd >= 0;
    } else {
      stream.open(path, std::ios::binary | std::ios::trunc);
      return stream.is_open();
    }
  }

  void Write(const std::string &key, const std::string &value) {
    if (fd >= 0)
      WriteRecordFd(fd, key, value);
    else
      WriteRecord(stream, key, value);
  }

  void Close() {
    if (stream.is_open()) stream.close();
    if (fd >= 0) { ::close(fd); fd = -1; }
  }

  ~OutFile() { Close(); }
};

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
// Phase 2: mixed  (split + convert + index in one pass)
// ---------------------------------------------------------------------------
int RunMixedPhase(const Options &opt) {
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
    std::cerr << "[mixed] cannot read data dir " << opt.data_dir << ": " << ec.message() << "\n";
    return 1;
  }
  if (input_files.empty()) {
    std::cerr << "[mixed] no \"" << opt.file_prefix << ".*.dat\" files found in "
              << opt.data_dir << " -- run phase \"generate\" first\n";
    return 1;
  }
  std::sort(input_files.begin(), input_files.end());

  // Partition files across concurrent processes.
  {
    std::vector<fs::path> my_files;
    for (size_t i = 0; i < input_files.size(); ++i) {
      if (static_cast<int>(i % opt.n_procs) == opt.proc_id)
        my_files.push_back(input_files[i]);
    }
    input_files = std::move(my_files);
  }
  if (input_files.empty()) {
    std::cout << "[mixed] proc " << opt.proc_id << "/" << opt.n_procs
              << " has no input files to process. Exiting.\n";
    return 0;
  }

  // Remove stale output files from a previous run.
  const std::string conv_ext = "." + opt.to_format;
  if (fs::exists(opt.out_dir)) {
    for (const auto &entry : fs::directory_iterator(opt.out_dir, ec)) {
      if (!entry.is_regular_file()) continue;
      const std::string name = entry.path().filename().string();
      const std::string ext  = entry.path().extension().string();
      if (name.rfind(opt.file_prefix, 0) != 0) continue;
      if ((ext == conv_ext && name.find(".group") != std::string::npos) ||
          (ext == ".dat"   && name.find(".idx")   != std::string::npos)) {
        fs::remove(entry.path(), ec);
        if (ec)
          std::cerr << "[mixed] warning: could not remove " << entry.path()
                    << ": " << ec.message() << "\n";
      }
    }
  }
  fs::create_directories(opt.out_dir, ec);
  if (ec) {
    std::cerr << "[mixed] cannot create out dir " << opt.out_dir << ": " << ec.message() << "\n";
    return 1;
  }

  // Build shared parser and transformers.
  mycelium::ProtobufParser parser(std::make_unique<data::ByteRow>());
  mycelium::Converter      converter;
  mycelium::Augmenter      augmenter(opt.index_cols);

  // Convert encoder (one shared instance).
  std::unique_ptr<mycelium::Encoder> conv_encoder;
  if (opt.to_format == "json")
    conv_encoder = std::make_unique<mycelium::JsonEncoder>();
  else
    conv_encoder = std::make_unique<mycelium::CsvEncoder>();

  // Index encoders: one per index definition (the Augmenter always returns a
  // 4-field ParsedRow regardless of index width, so num_cols=4).
  const size_t n_indexes = opt.index_cols.size();
  std::vector<std::unique_ptr<mycelium::ProtobufBytesRowEncoder>> idx_encoders;
  idx_encoders.reserve(n_indexes);
  for (size_t i = 0; i < n_indexes; ++i)
    idx_encoders.push_back(std::make_unique<mycelium::ProtobufBytesRowEncoder>(4));

  // Distributor + per-group split encoders are initialised lazily from the
  // first row (we don't know field_count until we parse one).
  std::shared_ptr<mycelium::Distributor> distributor;
  std::vector<std::unique_ptr<mycelium::ProtobufBytesRowEncoder>> split_encoders;
  bool schema_initialized = false;
  size_t n_groups_actual  = 0;

  // Log configuration.
  std::cout << "[mixed] split groups : " << opt.groups << "\n";
  std::cout << "[mixed] convert to   : " << opt.to_format << "\n";
  for (size_t i = 0; i < n_indexes; ++i) {
    std::cout << "[mixed] index " << i << "      : cols [";
    for (size_t c = 0; c < opt.index_cols[i].size(); ++c) {
      if (c) std::cout << ",";
      std::cout << opt.index_cols[i][c];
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

      // Open output files for this input file:
      //   split+convert : stem.group<N>.<ext>
      //   index         : stem.idx<M>.dat
      // We open them lazily after schema_initialized, so wrap in a lambda.

      std::vector<OutFile> group_outs;
      std::vector<OutFile> idx_outs(n_indexes);

      auto open_outputs = [&]() -> bool {
        group_outs.resize(n_groups_actual);
        for (size_t g = 0; g < n_groups_actual; ++g) {
          const std::string path =
              opt.out_dir + "/" + stem + ".group" + std::to_string(g) + conv_ext;
          if (!group_outs[g].Open(path, opt.sync_output)) {
            std::cerr << "[mixed] cannot open group output: " << path << "\n";
            return false;
          }
        }
        for (size_t idx = 0; idx < n_indexes; ++idx) {
          const std::string path =
              opt.out_dir + "/" + stem + ".idx" + std::to_string(idx) + ".dat";
          if (!idx_outs[idx].Open(path, opt.sync_output)) {
            std::cerr << "[mixed] cannot open index output: " << path << "\n";
            return false;
          }
        }
        return true;
      };

      auto close_outputs = [&]() {
        for (auto &f : group_outs) f.Close();
        group_outs.clear();
        for (auto &f : idx_outs)   f.Close();
      };

      // process_record: the hot path — parse, split+convert, index, write.
      bool outputs_open = schema_initialized;
      if (schema_initialized && !open_outputs()) {
        close_outputs();
        return 1;
      }

      auto process_record = [&](const std::string &key, const std::string &value) -> bool {
        mycelium::Result<mycelium::ParsedRow> parsed = parser.Parse(value);
        if (!parsed.ok()) { ++rows_failed; return true; }
        const mycelium::ParsedRow &row = *parsed;

        // --- Lazy schema initialisation (first record only) ---
        if (!schema_initialized) {
          auto col_groups = ComputeColumnGroups(static_cast<int>(row.size()), opt.groups);
          if (col_groups.empty()) {
            std::cerr << "[mixed] cannot split " << row.size() << "-column row into "
                      << opt.groups << " group(s)\n";
            return false;
          }
          n_groups_actual = col_groups.size();
          distributor     = std::make_shared<mycelium::Distributor>(col_groups);
          split_encoders.reserve(n_groups_actual);
          for (size_t g = 0; g < n_groups_actual; ++g)
            split_encoders.push_back(
                std::make_unique<mycelium::ProtobufBytesRowEncoder>(col_groups[g].size()));
          schema_initialized = true;
          if (!open_outputs()) return false;
          outputs_open = true;
        }

        // --- SPLIT + CONVERT ---
        // Distributor splits the row into column groups; Converter passes each
        // group through unchanged so conv_encoder re-serialises in target format.
        const std::vector<mycelium::ParsedRow> split_rows =
            distributor->Transform(key, row);

        for (size_t g = 0; g < split_rows.size() && g < n_groups_actual; ++g) {
          const std::vector<mycelium::ParsedRow> conv_rows =
              converter.Transform(key, split_rows[g]);
          for (const mycelium::ParsedRow &cr : conv_rows) {
            for (const mycelium::ByteBuffer &buf : conv_encoder->Serialize(cr)) {
              const std::string out_value(buf.begin(), buf.end());
              group_outs[g].Write(key, out_value);
            }
          }
        }

        // --- INDEX ---
        // Augmenter produces one index-entry ParsedRow per configured index.
        const std::vector<mycelium::ParsedRow> index_rows =
            augmenter.Transform(key, row);

        for (size_t idx = 0; idx < index_rows.size() && idx < n_indexes; ++idx) {
          const mycelium::ParsedRow &ir = index_rows[idx];
          const std::string index_key   = BuildIndexKey(ir, key);
          for (const mycelium::ByteBuffer &buf : idx_encoders[idx]->Serialize(ir)) {
            const std::string index_value(buf.begin(), buf.end());
            idx_outs[idx].Write(index_key, index_value);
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
          std::cerr << "[mixed] cannot open (O_DIRECT) " << fpath << "\n";
          close_outputs();
          continue;
        }
        while (ReadRecordDirect(dr, key, value)) {
          if (!process_record(key, value)) { ok = false; break; }
        }
      } else {
        std::ifstream in(fpath, std::ios::binary);
        if (!in) {
          std::cerr << "[mixed] cannot open " << fpath << "\n";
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
  std::cout << "[mixed] elapsed: " << sec << "s\n";
  std::cout << "[mixed] done: " << rows_processed << " row(s) processed, " << rows_failed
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
  if (opt.phase == "mixed" || opt.phase == "both") {
    if (int rc = RunMixedPhase(opt)) return rc;
  }
  return 0;
}
