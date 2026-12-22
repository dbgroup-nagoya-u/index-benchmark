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
#include "dbgroup/index_benchmark/workload/sosd.hpp"

// C++ standard libraries
#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifdef INDEX_BENCH_USE_BLOSC2
// external libraries
#include <blosc2.h>
#include <blosc2/filters-registry.h>
#endif

namespace dbgroup::index_bench
{
namespace
{
/*############################################################################*
 * Static assertions
 *############################################################################*/

static_assert(std::endian::native == std::endian::little,
              "SOSD datasets are read and written on little-endian machines.");

/*############################################################################*
 * Local utilities
 *############################################################################*/

/**
 * @brief Run a function over evenly divided ranges in parallel.
 *
 * @tparam Func A class of functions receiving `begin` and `end` positions.
 * @param size The size of the entire range.
 * @param thread_num The number of threads.
 * @param func A function to be run.
 */
template <class Func>
void
ParallelFor(  //
    const size_t size,
    size_t thread_num,
    const Func& func)
{
  thread_num = std::clamp<size_t>(thread_num, 1, std::max<size_t>(size, 1));
  std::vector<std::exception_ptr> errors(thread_num);
  std::vector<std::thread> threads{};
  threads.reserve(thread_num);
  for (size_t i = 0; i < thread_num; ++i) {
    threads.emplace_back([&, i] {
      try {
        func(size * i / thread_num, size * (i + 1) / thread_num);
      } catch (...) {
        errors[i] = std::current_exception();
      }
    });
  }
  for (auto& t : threads) {
    t.join();
  }
  for (const auto& e : errors) {
    if (e) std::rethrow_exception(e);
  }
}

/**
 * @param key_size The size of keys in bytes.
 * @throw std::invalid_argument if the size is neither 4 nor 8.
 */
void
CheckKeySize(  //
    const size_t key_size)
{
  if (key_size != sizeof(uint32_t) && key_size != sizeof(uint64_t)) {
    throw std::invalid_argument{"SOSD keys must be 4 or 8 bytes."};
  }
}

/**
 * @brief Check the number of keys in a dataset against its size in bytes.
 *
 * @param path The path of a dataset.
 * @param key_num The number of keys in the header.
 * @param key_size The size of keys in bytes.
 * @param byte_size The size of the dataset in bytes.
 * @throw std::runtime_error if the sizes do not match.
 */
void
CheckDatasetSize(  //
    const std::filesystem::path& path,
    const uint64_t key_num,
    const size_t key_size,
    const uint64_t byte_size)
{
  if (key_num > (byte_size - kSOSDHeaderSize) / key_size
      || kSOSDHeaderSize + (key_num * key_size) != byte_size) {
    throw std::runtime_error{"The size of " + path.string() + " does not match "
                             + std::to_string(key_num) + " keys of " + std::to_string(key_size)
                             + " bytes; check its key type."};
  }
}

/**
 * @brief Read keys of a given type from an uncompressed SOSD dataset.
 *
 * @tparam T The type of keys.
 * @param path The path of a dataset.
 * @param thread_num The number of threads for reading keys.
 * @return The keys in the dataset.
 */
template <class T>
auto
ReadRawKeys(  //
    const std::filesystem::path& path,
    const size_t thread_num)  //
    -> std::vector<T>
{
  std::ifstream ifs{path, std::ios::binary};
  if (!ifs) {
    throw std::runtime_error{"The dataset cannot be opened: " + path.string()};
  }
  uint64_t key_num{};
  if (!ifs.read(reinterpret_cast<char*>(&key_num), sizeof(key_num))) {
    throw std::runtime_error{"The dataset has no header: " + path.string()};
  }
  CheckDatasetSize(path, key_num, sizeof(T), std::filesystem::file_size(path));

  std::vector<T> keys(key_num);
  ParallelFor(key_num, thread_num, [&](const size_t begin, const size_t end) {
    std::ifstream in{path, std::ios::binary};
    in.seekg(static_cast<std::streamoff>(kSOSDHeaderSize + (begin * sizeof(T))));
    if (!in.read(reinterpret_cast<char*>(keys.data() + begin),
                 static_cast<std::streamsize>((end - begin) * sizeof(T)))) {
      throw std::runtime_error{"The dataset cannot be read: " + path.string()};
    }
  });
  return keys;
}

/**
 * @brief Write keys of a given size as an uncompressed SOSD dataset.
 *
 * @param path The path of a dataset.
 * @param keys Keys to be written.
 * @param key_size The size of keys in bytes.
 */
void
WriteRawKeys(  //
    const std::filesystem::path& path,
    const std::vector<uint64_t>& keys,
    const size_t key_size)
{
  std::ofstream ofs{path, std::ios::binary | std::ios::trunc};
  const uint64_t key_num = keys.size();
  ofs.write(reinterpret_cast<const char*>(&key_num), sizeof(key_num));
  if (key_size == sizeof(uint64_t)) {
    ofs.write(reinterpret_cast<const char*>(keys.data()),
              static_cast<std::streamsize>(keys.size() * sizeof(uint64_t)));
  } else {
    constexpr size_t kBufSize = 1UL << 20UL;
    std::vector<uint32_t> buf{};
    buf.reserve(kBufSize);
    for (size_t i = 0; i < keys.size(); i += kBufSize) {
      const auto end = std::min(i + kBufSize, keys.size());
      buf.assign(keys.begin() + static_cast<std::ptrdiff_t>(i),
                 keys.begin() + static_cast<std::ptrdiff_t>(end));
      ofs.write(reinterpret_cast<const char*>(buf.data()),
                static_cast<std::streamsize>(buf.size() * sizeof(uint32_t)));
    }
  }
  if (!ofs.flush()) {
    throw std::runtime_error{"The dataset cannot be written: " + path.string()};
  }
}

#ifdef INDEX_BENCH_USE_BLOSC2

/// @brief The size of chunks of Blosc2 frames (a multiple of key sizes).
constexpr size_t kBlosc2ChunkSize = 8UL << 20UL;

/// @brief The level of ZSTD for compressing Blosc2 frames.
constexpr uint8_t kBlosc2CompressionLevel = 5;

/// @brief The name of a variable-length metalayer for the format.
constexpr const char* kFormatMetaName = "format";

/// @brief The name of a variable-length metalayer for the type of keys.
constexpr const char* kKeyTypeMetaName = "key_type";

/**
 * @param key_size The size of keys in bytes.
 * @return The name of the type of keys.
 */
auto
GetKeyTypeName(             //
    const size_t key_size)  //
    -> std::string_view
{
  return key_size == sizeof(uint32_t) ? "uint32" : "uint64";
}

/**
 * @brief Initialize and finalize the Blosc2 library.
 */
struct Blosc2Library {
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  Blosc2Library() { blosc2_init(); }

  Blosc2Library(const Blosc2Library&) = delete;
  Blosc2Library(Blosc2Library&&) = delete;

  auto operator=(const Blosc2Library&) -> Blosc2Library& = delete;
  auto operator=(Blosc2Library&&) -> Blosc2Library& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~Blosc2Library() { blosc2_destroy(); }
};

/**
 * @brief Initialize the Blosc2 library at the first call.
 */
void
InitBlosc2()
{
  static const Blosc2Library library{};
}

/**
 * @brief A deleter of super-chunks.
 */
struct SChunkDeleter {
  void
  operator()(  //
      blosc2_schunk* schunk) const noexcept
  {
    blosc2_schunk_free(schunk);
  }
};

/// @brief A super-chunk released automatically.
using SChunkPtr = std::unique_ptr<blosc2_schunk, SChunkDeleter>;

/**
 * @param str A short string (less than 32 bytes).
 * @return The string encoded as a msgpack fixstr, which python-blosc2 can read.
 */
auto
EncodeMsgpackStr(                //
    const std::string_view str)  //
    -> std::vector<uint8_t>
{
  constexpr uint8_t kFixStr = 0xA0;
  std::vector<uint8_t> buf{};
  buf.reserve(str.size() + 1);
  buf.emplace_back(kFixStr | static_cast<uint8_t>(str.size()));
  buf.insert(buf.end(), str.begin(), str.end());
  return buf;
}

/**
 * @param schunk A super-chunk.
 * @param name The name of a variable-length metalayer.
 * @param expected The expected content.
 * @retval true if the metalayer does not exist or has the expected content.
 * @retval false otherwise.
 */
auto
CheckVLMeta(  //
    blosc2_schunk* schunk,
    const char* name,
    const std::string_view expected)  //
    -> bool
{
  if (blosc2_vlmeta_exists(schunk, name) < 0) return true;

  uint8_t* content{};
  int32_t len{};
  if (blosc2_vlmeta_get(schunk, name, &content, &len) < 0) return false;
  const auto& encoded = EncodeMsgpackStr(expected);
  const auto matched =
      std::cmp_equal(len, encoded.size()) && std::equal(encoded.begin(), encoded.end(), content);
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,hicpp-no-malloc,cppcoreguidelines-owning-memory)
  std::free(content);
  return matched;
}

/**
 * @brief Read keys of a given type from a Blosc2 frame.
 *
 * @tparam T The type of keys.
 * @param path The path of a dataset.
 * @param schunk The super-chunk of the frame.
 * @return The keys in the dataset.
 */
template <class T>
auto
ReadBlosc2Keys(  //
    const std::filesystem::path& path,
    blosc2_schunk* schunk)  //
    -> std::vector<T>
{
  constexpr int64_t kHeaderItems = kSOSDHeaderSize / sizeof(T);
  if (std::cmp_less(schunk->nbytes, kSOSDHeaderSize)) {
    throw std::runtime_error{"The dataset has no header: " + path.string()};
  }
  std::array<T, kHeaderItems> header{};
  if (blosc2_schunk_get_slice_buffer(schunk, 0, kHeaderItems, header.data()) < 0) {
    throw std::runtime_error{"The header cannot be decompressed: " + path.string()};
  }
  uint64_t key_num{};
  std::memcpy(&key_num, header.data(), sizeof(key_num));
  CheckDatasetSize(path, key_num, sizeof(T), static_cast<uint64_t>(schunk->nbytes));

  std::vector<T> keys(key_num);
  const auto stop = kHeaderItems + static_cast<int64_t>(key_num);
  if (key_num > 0 && blosc2_schunk_get_slice_buffer(schunk, kHeaderItems, stop, keys.data()) < 0) {
    throw std::runtime_error{"The dataset cannot be decompressed: " + path.string()};
  }
  return keys;
}

/**
 * @brief Load keys from a Blosc2 frame.
 *
 * @param path The path of a dataset.
 * @param key_size The size of keys in bytes, or zero to use the type size.
 * @param thread_num The number of threads for decompressing keys.
 * @return The keys in the dataset.
 */
auto
LoadBlosc2Keys(  //
    const std::filesystem::path& path,
    size_t key_size,
    const size_t thread_num)  //
    -> std::vector<uint64_t>
{
  InitBlosc2();
  const SChunkPtr schunk{blosc2_schunk_open(path.c_str())};
  if (!schunk) {
    throw std::runtime_error{"The Blosc2 frame cannot be opened: " + path.string()};
  }
  const auto typesize = static_cast<size_t>(schunk->typesize);
  if (key_size == 0) {
    key_size = typesize;
  }
  CheckKeySize(key_size);
  if (typesize != key_size) {
    throw std::invalid_argument{"The type size of " + path.string() + " ("
                                + std::to_string(typesize) + ") does not match the key type."};
  }
  if (!CheckVLMeta(schunk.get(), kFormatMetaName, "sosd")
      || !CheckVLMeta(schunk.get(), kKeyTypeMetaName, GetKeyTypeName(key_size))) {
    throw std::runtime_error{"The Blosc2 frame is not an SOSD dataset of the key type: "
                             + path.string()};
  }

  // decompress chunks by using the given number of threads
  auto dparams = BLOSC2_DPARAMS_DEFAULTS;
  dparams.nthreads =
      static_cast<int16_t>(std::min<size_t>(thread_num, std::numeric_limits<int16_t>::max()));
  dparams.schunk = schunk.get();
  blosc2_free_ctx(schunk->dctx);
  schunk->dctx = blosc2_create_dctx(dparams);

  if (key_size == sizeof(uint64_t)) return ReadBlosc2Keys<uint64_t>(path, schunk.get());
  const auto& keys = ReadBlosc2Keys<uint32_t>(path, schunk.get());
  return {keys.begin(), keys.end()};
}

/**
 * @brief Compress keys into a Blosc2 frame of the SOSD format.
 *
 * @param path The path of a dataset.
 * @param keys Keys to be written.
 * @param key_size The size of keys in bytes.
 * @param thread_num The number of threads for compressing keys.
 */
void
SaveBlosc2Keys(  //
    const std::filesystem::path& path,
    const std::vector<uint64_t>& keys,
    const size_t key_size,
    const size_t thread_num)
{
  InitBlosc2();
  auto cparams = BLOSC2_CPARAMS_DEFAULTS;
  cparams.typesize = static_cast<int32_t>(key_size);
  cparams.compcode = BLOSC_ZSTD;
  cparams.clevel = kBlosc2CompressionLevel;
  cparams.nthreads =
      static_cast<int16_t>(std::min<size_t>(thread_num, std::numeric_limits<int16_t>::max()));
  cparams.filters[BLOSC2_MAX_FILTERS - 2] = BLOSC_SHUFFLE;
  cparams.filters[BLOSC2_MAX_FILTERS - 1] = BLOSC_FILTER_BYTEDELTA;
  cparams.filters_meta[BLOSC2_MAX_FILTERS - 1] = 0;  // use the type size

  std::filesystem::remove(path);
  auto urlpath = path.string();
  auto storage = BLOSC2_STORAGE_DEFAULTS;
  storage.contiguous = true;
  storage.urlpath = urlpath.data();
  storage.cparams = &cparams;
  const SChunkPtr schunk{blosc2_schunk_new(&storage)};
  if (!schunk) {
    throw std::runtime_error{"The Blosc2 frame cannot be created: " + path.string()};
  }

  // serialize the header and keys into chunks of whole items
  const uint64_t key_num = keys.size();
  const auto header_items = kSOSDHeaderSize / key_size;
  const auto item_num = header_items + key_num;
  const auto items_per_chunk = kBlosc2ChunkSize / key_size;
  std::vector<uint8_t> buf(kBlosc2ChunkSize);
  for (size_t begin = 0; begin < item_num; begin += items_per_chunk) {
    const auto end = std::min(begin + items_per_chunk, item_num);
    for (size_t i = begin; i < end; ++i) {
      constexpr size_t kBitsPerByte = 8;
      const auto val =
          i < header_items ? key_num >> (i * key_size * kBitsPerByte) : keys[i - header_items];
      std::memcpy(&buf[(i - begin) * key_size], &val, key_size);
    }
    const auto len = static_cast<int32_t>((end - begin) * key_size);
    if (blosc2_schunk_append_buffer(schunk.get(), buf.data(), len) < 0) {
      throw std::runtime_error{"Keys cannot be compressed: " + path.string()};
    }
  }

  // record the format for validation
  for (const auto& [name, content] : {std::pair{kFormatMetaName, std::string_view{"sosd"}},
                                      std::pair{kKeyTypeMetaName, GetKeyTypeName(key_size)}}) {
    auto encoded = EncodeMsgpackStr(content);
    if (blosc2_vlmeta_add(schunk.get(), name, encoded.data(), static_cast<int32_t>(encoded.size()),
                          nullptr)
        < 0) {
      throw std::runtime_error{"The metadata cannot be written: " + path.string()};
    }
  }
}

#endif  // INDEX_BENCH_USE_BLOSC2

/**
 * @brief Check that keys are sorted and remove duplicate ones with a warning.
 *
 * @param path The path of a dataset.
 * @param keys Keys loaded from the dataset.
 * @param thread_num The number of threads for checking keys.
 */
void
NormalizeKeys(  //
    const std::filesystem::path& path,
    std::vector<uint64_t>& keys,
    const size_t thread_num)
{
  if (keys.empty()) {
    throw std::runtime_error{"The dataset has no keys: " + path.string()};
  }
  ParallelFor(keys.size() - 1, thread_num, [&](const size_t begin, const size_t end) {
    for (size_t i = begin; i < end; ++i) {
      if (keys[i] > keys[i + 1]) {
        throw std::runtime_error{"The dataset has unsorted keys at position "
                                 + std::to_string(i + 1) + ": " + path.string()};
      }
    }
  });

  const auto key_num = keys.size();
  keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
  if (keys.size() < key_num) {
    std::cerr << "WARNING: removed " << key_num - keys.size() << " duplicate keys from "
              << path.string() << ".\n";
  }
}

}  // namespace

/*############################################################################*
 * Utility functions
 *############################################################################*/

auto
IsBlosc2Frame(                          //
    const std::filesystem::path& path)  //
    -> bool
{
  const auto& ext = path.extension();
  return ext == ".b2frame" || ext == ".b2f";
}

auto
ParseSOSDKeyType(                     //
    const std::string_view key_type)  //
    -> size_t
{
  if (key_type == "uint64") return sizeof(uint64_t);
  if (key_type == "uint32") return sizeof(uint32_t);
  throw std::invalid_argument{"Unknown key type of SOSD datasets: " + std::string{key_type}};
}

auto
LoadSOSDKeys(  //
    const std::filesystem::path& path,
    const size_t key_size,
    const size_t thread_num)  //
    -> std::vector<uint64_t>
{
  std::vector<uint64_t> keys{};
  if (IsBlosc2Frame(path)) {
#ifdef INDEX_BENCH_USE_BLOSC2
    keys = LoadBlosc2Keys(path, key_size, thread_num);
#else
    throw std::runtime_error{"Blosc2 frames require INDEX_BENCH_USE_BLOSC2."};
#endif
  } else {
    const auto size = key_size == 0 ? kDefaultSOSDKeySize : key_size;
    CheckKeySize(size);
    if (size == sizeof(uint64_t)) {
      keys = ReadRawKeys<uint64_t>(path, thread_num);
    } else {
      const auto& raw = ReadRawKeys<uint32_t>(path, thread_num);
      keys.assign(raw.begin(), raw.end());
    }
  }
  NormalizeKeys(path, keys, thread_num);
  return keys;
}

void
SaveSOSDKeys(  //
    const std::filesystem::path& path,
    const std::vector<uint64_t>& keys,
    const size_t key_size,
    [[maybe_unused]] const size_t thread_num)
{
  CheckKeySize(key_size);
  if (!std::is_sorted(keys.begin(), keys.end())) {
    throw std::invalid_argument{"SOSD datasets require sorted keys."};
  }
  if (key_size == sizeof(uint32_t) && !keys.empty()
      && keys.back() > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument{"Keys do not fit in uint32."};
  }

  if (IsBlosc2Frame(path)) {
#ifdef INDEX_BENCH_USE_BLOSC2
    SaveBlosc2Keys(path, keys, key_size, thread_num);
#else
    throw std::runtime_error{"Blosc2 frames require INDEX_BENCH_USE_BLOSC2."};
#endif
  } else {
    WriteRawKeys(path, keys, key_size);
  }
}

}  // namespace dbgroup::index_bench
