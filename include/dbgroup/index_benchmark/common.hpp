/*
 * Copyright 2021 Database Group, Nagoya University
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

#ifndef DBGROUP_INDEX_BENCHMARK_COMMON_HPP_
#define DBGROUP_INDEX_BENCHMARK_COMMON_HPP_

// C++ standard libraries
#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

// our libraries
#include <dbgroup/random/splitmix64.hpp>

namespace dbgroup::index_bench
{
/*############################################################################*
 * Global types
 *############################################################################*/

/**
 * @brief A list of index read/write operations.
 *
 */
enum OPType : uint8_t {
  /// @brief Read the payload of a key.
  kRead,

  /// @brief Scan records from a key.
  kScan,

  /// @brief Scan records from the head of an index.
  kScanLatest,

  /// @brief Write a key/payload pair blindly.
  kWrite,

  /// @brief Insert or update a key/payload pair.
  kUpsert,

  /// @brief Insert a key/payload pair if the key does not exist.
  kInsert,

  /// @brief Update the payload of an existing key.
  kUpdate,

  /// @brief Perform an available insert-like operation.
  kInsertRelevant,

  /// @brief Perform an available update-like operation.
  kUpdateRelevant,

  /// @brief Delete a key and its payload.
  kDelete,

  /// @brief Delete a key and then insert it again.
  kDeleteAndInsert,

  /// @brief The number of operation types.
  kTotalNum,
};

/**
 * @brief The names of an operation type.
 *
 */
struct OPName {
  /// @brief The name used in workload files.
  std::string_view key;

  /// @brief The label used in benchmark results.
  std::string_view label;
};

/// @brief Using 64-bit integers as keys.
using UIntKey = uint64_t;

/// @brief Using cstrings as keys.
using StrKey = char*;

/**
 * @brief Using 64-bit integers as payloads.
 *
 * @note Every payload must be less than 2^63 (i.e., its MSB must be unset)
 * because some competitors (e.g., ARTs) use the MSB of inlined payloads.
 */
using Payload = uint64_t;

/// @brief A lightweight random engine for generating workloads.
using RandEngine = ::dbgroup::random::SplitMix64;

/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The expected maximum length of variable-length data.
constexpr size_t kMaxVarLenSize = static_cast<size_t>(INDEX_BENCH_MAX_VARLEN_DATA_SIZE);

/// @brief The default page size for competitors that receive one.
constexpr size_t kDefaultPageSize = static_cast<size_t>(INDEX_BENCH_PAGE_SIZE);

/// @brief The expected maximum number of cores.
constexpr size_t kMaxCoreNum = static_cast<size_t>(INDEX_BENCH_MAX_CORE_NUM);

/// @brief The names of operation types, indexed by `OPType`.
constexpr std::array<OPName, kTotalNum> kOPNames = {{
    {"read", "Read"},
    {"scan", "Scan"},
    {"scan_latest", "ScanLatest"},
    {"write", "Write"},
    {"upsert", "Upsert"},
    {"insert", "Insert"},
    {"update", "Update"},
    {"insert_relevant", "Insert"},
    {"update_relevant", "Update"},
    {"delete", "Delete"},
    {"delete_and_insert", "Del&Ins"},
}};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_COMMON_HPP_
