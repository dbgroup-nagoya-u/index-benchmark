/*
 * Copyright 2026 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// the corresponding header
#include "dbgroup/index_benchmark/workload/string_dataset.hpp"

// C++ standard libraries
#include <algorithm>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <ios>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

// external libraries
#include <zstd.h>

namespace dbgroup::index_bench
{
namespace
{
/*############################################################################*
 * Local constants
 *############################################################################*/

/// @brief The size of buffers for streaming compression.
constexpr size_t kStreamBufSize = 1UL << 20UL;

/// @brief Characters that keys cannot contain.
constexpr std::string_view kInvalidChars{"\n\r\0", 3};

/*############################################################################*
 * Local utilities
 *############################################################################*/

/**
 * @brief A deleter of Zstandard contexts.
 */
struct ZstdDeleter {
  void
  operator()(  //
      ZSTD_DCtx* dctx) const noexcept
  {
    ZSTD_freeDCtx(dctx);
  }

  void
  operator()(  //
      ZSTD_CCtx* cctx) const noexcept
  {
    ZSTD_freeCCtx(cctx);
  }
};

/**
 * @param path The path of a file.
 * @return The bytes of the file.
 */
auto
ReadFile(                               //
    const std::filesystem::path& path)  //
    -> std::vector<char>
{
  std::ifstream ifs{path, std::ios::binary};
  if (!ifs) {
    throw std::runtime_error{"The dataset cannot be opened: " + path.string()};
  }
  std::vector<char> buf(std::filesystem::file_size(path));
  if (!ifs.read(buf.data(), static_cast<std::streamsize>(buf.size()))) {
    throw std::runtime_error{"The dataset cannot be read: " + path.string()};
  }
  return buf;
}

/**
 * @param path The path of a Zstandard file.
 * @param src The compressed bytes of the file (one or more frames).
 * @return The decompressed bytes.
 */
auto
DecompressZstd(  //
    const std::filesystem::path& path,
    const std::vector<char>& src)  //
    -> std::vector<char>
{
  const std::unique_ptr<ZSTD_DCtx, ZstdDeleter> dctx{ZSTD_createDCtx()};
  if (!dctx) {
    throw std::runtime_error{"A Zstandard context cannot be created."};
  }

  // reserve memory by the size of the first frame if recorded
  std::vector<char> dst{};
  const auto size = ZSTD_getFrameContentSize(src.data(), src.size());
  if (size != ZSTD_CONTENTSIZE_UNKNOWN && size != ZSTD_CONTENTSIZE_ERROR) {
    dst.reserve(size + kStreamBufSize + 1);
  }

  ZSTD_inBuffer in{src.data(), src.size(), 0};
  size_t ret = 0;
  while (true) {
    const auto old_size = dst.size();
    dst.resize(old_size + kStreamBufSize);
    ZSTD_outBuffer out{&dst[old_size], kStreamBufSize, 0};
    ret = ZSTD_decompressStream(dctx.get(), &out, &in);
    if (ZSTD_isError(ret)) {
      throw std::runtime_error{"The dataset cannot be decompressed (" + path.string()
                               + "): " + ZSTD_getErrorName(ret)};
    }
    dst.resize(old_size + out.pos);
    if (in.pos == in.size && out.pos < out.size) break;
  }
  if (ret != 0) {
    throw std::runtime_error{"The dataset is truncated: " + path.string()};
  }
  return dst;
}

/**
 * @brief Write text to a plain or Zstandard file through a buffer.
 */
class TextWriter
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param path The path of a file to be overwritten.
   * @param total_size The total size of text.
   * @param level The compression level of Zstandard.
   * @param thread_num The number of threads for compression.
   */
  TextWriter(  //
      const std::filesystem::path& path,
      const size_t total_size,
      const int level,
      const size_t thread_num)
      : path_{path}
      , ofs_{path, std::ios::binary | std::ios::trunc}
  {
    if (!ofs_) {
      throw std::runtime_error{"The dataset cannot be created: " + path.string()};
    }
    buf_.reserve(kStreamBufSize);
    if (!IsZstdFile(path)) return;

    cctx_.reset(ZSTD_createCCtx());
    if (!cctx_) {
      throw std::runtime_error{"A Zstandard context cannot be created."};
    }
    ZSTD_CCtx_setParameter(cctx_.get(), ZSTD_c_compressionLevel, level);
    ZSTD_CCtx_setParameter(cctx_.get(), ZSTD_c_checksumFlag, 1);
    if (thread_num > 1) {
      // this fails without errors if Zstandard does not support threads
      ZSTD_CCtx_setParameter(cctx_.get(), ZSTD_c_nbWorkers, static_cast<int>(thread_num));
    }
    ZSTD_CCtx_setPledgedSrcSize(cctx_.get(), total_size);
    out_.resize(ZSTD_CStreamOutSize());
  }

  TextWriter(const TextWriter&) = delete;
  TextWriter(TextWriter&&) = delete;

  auto operator=(const TextWriter&) -> TextWriter& = delete;
  auto operator=(TextWriter&&) -> TextWriter& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~TextWriter() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @param str A string to be written.
   */
  void
  Write(  //
      const std::string_view str)
  {
    if (buf_.size() + str.size() > kStreamBufSize) {
      Flush(ZSTD_e_continue);
    }
    buf_.append(str);
  }

  /**
   * @brief Write the remaining text and close the file.
   */
  void
  Close()
  {
    Flush(ZSTD_e_end);
    if (!ofs_.flush()) {
      throw std::runtime_error{"The dataset cannot be written: " + path_.string()};
    }
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param mode A directive of Zstandard for flushing.
   */
  void
  Flush(  //
      const ZSTD_EndDirective mode)
  {
    if (!cctx_) {
      ofs_.write(buf_.data(), static_cast<std::streamsize>(buf_.size()));
      buf_.clear();
      return;
    }

    ZSTD_inBuffer in{buf_.data(), buf_.size(), 0};
    while (true) {
      ZSTD_outBuffer out{out_.data(), out_.size(), 0};
      const auto remaining = ZSTD_compressStream2(cctx_.get(), &out, &in, mode);
      if (ZSTD_isError(remaining)) {
        throw std::runtime_error{"The dataset cannot be compressed (" + path_.string()
                                 + "): " + ZSTD_getErrorName(remaining)};
      }
      ofs_.write(out_.data(), static_cast<std::streamsize>(out.pos));
      const auto done = mode == ZSTD_e_end ? remaining == 0 : in.pos == in.size;
      if (done) break;
    }
    buf_.clear();
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The path of the file.
  std::filesystem::path path_{};

  /// @brief An output stream of the file.
  std::ofstream ofs_{};

  /// @brief A buffer of text.
  std::string buf_{};

  /// @brief A buffer of compressed bytes.
  std::vector<char> out_{};

  /// @brief A Zstandard context (null for plain files).
  std::unique_ptr<ZSTD_CCtx, ZstdDeleter> cctx_{};
};

}  // namespace

/*############################################################################*
 * Utility functions
 *############################################################################*/

auto
IsZstdFile(                             //
    const std::filesystem::path& path)  //
    -> bool
{
  return path.extension() == ".zst";
}

auto
ReadStringLines(  //
    const std::filesystem::path& path,
    const bool has_header)  //
    -> StringDataset
{
  StringDataset dataset{};
  dataset.buffer = ReadFile(path);
  if (IsZstdFile(path)) {
    dataset.buffer = DecompressZstd(path, dataset.buffer);
  }
  auto& buf = dataset.buffer;
  auto& lines = dataset.strings;
  const auto size = buf.size();
  buf.emplace_back('\0');  // terminate the last line

  // split lines and replace line breaks with null characters
  lines.reserve(static_cast<size_t>(std::count(buf.begin(), buf.end(), '\n')) + 1);
  for (size_t begin = 0; begin < size;) {
    auto end = std::find(buf.begin() + static_cast<std::ptrdiff_t>(begin),
                         buf.begin() + static_cast<std::ptrdiff_t>(size), '\n')
               - buf.begin();
    const auto next = static_cast<size_t>(end) + 1;
    if (end > static_cast<std::ptrdiff_t>(begin) && buf[end - 1] == '\r') {
      --end;
    }
    buf[end] = '\0';
    lines.emplace_back(&buf[begin], static_cast<size_t>(end) - begin);
    begin = next;
  }
  if (!has_header) return dataset;

  // check the number of lines with the header
  if (lines.empty()) {
    throw std::runtime_error{"The dataset has no header: " + path.string()};
  }
  const auto header = lines.front();
  uint64_t num{};
  const auto [ptr, ec] = std::from_chars(header.data(), header.data() + header.size(), num);
  if (ec != std::errc{} || ptr != header.data() + header.size()) {
    throw std::runtime_error{"The first line of " + path.string()
                             + " must be the number of keys: " + std::string{header}};
  }
  lines.erase(lines.begin());
  if (num != lines.size()) {
    throw std::runtime_error{"The header of " + path.string() + " (" + std::to_string(num)
                             + ") does not match the number of keys ("
                             + std::to_string(lines.size()) + ")."};
  }
  return dataset;
}

auto
LoadStringKeys(  //
    const std::filesystem::path& path,
    const size_t max_size)  //
    -> StringDataset
{
  auto dataset = ReadStringLines(path, true);
  auto& keys = dataset.strings;
  if (keys.empty()) {
    throw std::runtime_error{"The dataset has no keys: " + path.string()};
  }

  // the header is the first line
  constexpr size_t kLineOffset = 2;
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto line = std::to_string(i + kLineOffset);
    if (keys[i].empty()) {
      throw std::runtime_error{"The dataset has an empty key at line " + line + ": "
                               + path.string()};
    }
    if (keys[i].size() + 1 > max_size) {
      throw std::runtime_error{
          "The dataset has a key of " + std::to_string(keys[i].size()) + " bytes at line " + line
          + ", which requires INDEX_BENCH_MAX_VARLEN_DATA_SIZE of at least "
          + std::to_string(keys[i].size() + 1) + " (including a null character): " + path.string()};
    }
    if (i > 0 && keys[i - 1] > keys[i]) {
      throw std::runtime_error{"The dataset has unsorted keys at line " + line + ": "
                               + path.string()};
    }
  }

  const auto key_num = keys.size();
  keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
  if (keys.size() < key_num) {
    std::cerr << "WARNING: removed " << key_num - keys.size() << " duplicate keys from "
              << path.string() << ".\n";
  }
  return dataset;
}

void
SaveStringKeys(  //
    const std::filesystem::path& path,
    const std::vector<std::string_view>& keys,
    const int level,
    const size_t thread_num)
{
  if (!std::is_sorted(keys.begin(), keys.end())) {
    throw std::invalid_argument{"String datasets require sorted keys."};
  }
  const auto header = std::to_string(keys.size()) + "\n";
  auto total_size = header.size();
  for (const auto& key : keys) {
    if (key.empty() || key.find_first_of(kInvalidChars) != std::string_view::npos) {
      throw std::invalid_argument{
          "Keys of string datasets must be non-empty and cannot contain line breaks or null "
          "characters."};
    }
    total_size += key.size() + 1;
  }

  TextWriter writer{path, total_size, level, thread_num};
  writer.Write(header);
  for (const auto& key : keys) {
    writer.Write(key);
    writer.Write("\n");
  }
  writer.Close();
}

}  // namespace dbgroup::index_bench
