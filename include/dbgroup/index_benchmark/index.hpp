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

#ifndef DBGROUP_INDEX_BENCHMARK_INDEX_HPP_
#define DBGROUP_INDEX_BENCHMARK_INDEX_HPP_

// C++ standard libraries
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>

// our libraries
#include <dbgroup/benchmark/parallel.hpp>
#include <dbgroup/benchmark/utility.hpp>
#include <dbgroup/index/concepts.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/random/permutation.hpp>
#include <dbgroup/thread/affinity.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for dealing with target indexes.
 *
 * @tparam Implementation A thread-safe index implementation.
 * @tparam OPEngine A class for generating index operations.
 * @tparam kHasPageSize A flag for passing a page size to the implementation.
 */
template <template <class K, class V, class... Others> class Implementation,
          class OPEngine,
          bool kHasPageSize = false>
class Index
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Key = OPEngine::Key;
  using Comp = std::conditional_t<  //
      std::is_same_v<Key, UIntKey>,
      std::less<Key>,
      index::CompareAsCString>;
  using Target = Implementation<Key, Payload, Comp>;

 public:
  /*##########################################################################*
   * Public types
   *##########################################################################*/

  /// @brief A class of operation types.
  using OPType = OPEngine::OPType;

  /// @brief A class of operation arguments.
  using Operation = OPEngine::Operation;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param page_size A page size (ignored if the target does not receive it).
   * @param max_retry The maximum number of retries of optimistic reads before
   * falling back to shared locks (ignored if the target does not receive it).
   */
  explicit Index(  //
      const size_t page_size,
      const std::optional<size_t> max_retry = std::nullopt)
      : index_{CreateTarget(page_size, max_retry)}
  {
  }

  Index(Index&&) = default;
  auto operator=(Index&&) -> Index& = default;

  // delete copies
  Index(const Index&) = delete;
  auto operator=(const Index&) -> Index& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~Index() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @param type An operation type.
   * @retval true if the target index can execute the given operation.
   * @retval false otherwise.
   */
  [[nodiscard]]
  static constexpr auto
  IsSupported(                     //
      const OPType type) noexcept  //
      -> bool
  {
    switch (type) {
      case kRead:
        return kHasRead;
      case kScan:
      case kScanBegin:
        return kHasScan;
      case kScanEnd:
        return kHasScanBackward;
      case kWrite:
        return kHasWrite;
      case kUpsert:
        return kHasUpsert;
      case kInsert:
        return kHasInsert;
      case kUpdate:
        return kHasUpdate;
      case kInsertRelevant:
        return kHasWrite || kHasInsert || kHasUpsert;
      case kUpdateRelevant:
        return kHasWrite || kHasUpdate;
      case kDelete:
        return kHasDelete;
      default:
        return false;
    }
  }

  /**
   * @retval true if the target index can report its memory usage.
   * @retval false otherwise.
   */
  [[nodiscard]]
  static constexpr auto
  CanReportMemoryUsage() noexcept  //
      -> bool
  {
    return index::HasMemoryUsage<Target>();
  }

  /*##########################################################################*
   * APIs for benchmark
   *##########################################################################*/

  /**
   * @brief Prepare the target index for the current worker thread.
   *
   */
  void
  SetUpForWorker()
  {
    if constexpr (index::HasSetUp<Target>()) {
      index_->SetUp();
    }
  }

  /**
   * @brief Do nothing before executing operations.
   *
   */
  void
  PreProcess() noexcept
  {
  }

  /**
   * @brief Execute a given operation on the target index.
   *
   * @param type The type of the operation.
   * @param ops The arguments of the operation.
   * @return The number of processed records.
   */
  auto
  Execute(  //
      const OPType type,
      const Operation& ops)  //
      -> size_t
  {
    constexpr auto kClosed = dbgroup::index::kClosed;
    constexpr auto kPayLen = sizeof(Payload);
    const auto& [key, key_len, payload, scan_size] = ops;
    size_t count = 1;  // NOLINT(misc-const-correctness): modified only by scans
    switch (type) {
      case kRead:
        if constexpr (kHasRead) {
          typename Target::PayloadBuf buf{};
          index_->Read(key, key_len, &buf);
          benchmark::DoNotOptimize(buf);
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kScan:
        if constexpr (kHasScan) {
          count = 0;
          for (auto&& iter = Scan(std::make_tuple(key, key_len, kClosed), scan_size);  //
               iter && count < scan_size;                                              //
               ++iter, ++count) {
            benchmark::DoNotOptimize(*iter);
          }
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kScanBegin:
        if constexpr (kHasScan) {
          count = 0;
          for (auto&& iter = Scan(std::nullopt, scan_size); iter && count < scan_size;
               ++iter, ++count) {
            benchmark::DoNotOptimize(*iter);
          }
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kScanEnd:
        if constexpr (kHasScanBackward) {
          count = 0;
          for (auto&& iter = index_->ScanBackward(std::nullopt, std::nullopt);
               iter && count < scan_size; ++iter, ++count) {
            benchmark::DoNotOptimize(*iter);
          }
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kWrite:
        if constexpr (kHasWrite) {
          index_->Write(key, key_len, payload, kPayLen);
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kUpsert:
        if constexpr (kHasUpsert) {
          index_->Upsert(key, key_len, payload, kPayLen);
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kInsert:
        if constexpr (kHasInsert) {
          index_->Insert(key, key_len, payload, kPayLen);
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kUpdate:
        if constexpr (kHasUpdate) {
          index_->Update(key, key_len, payload, kPayLen);
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kInsertRelevant:
        if constexpr (kHasWrite) {
          index_->Write(key, key_len, payload, kPayLen);
        } else if constexpr (kHasInsert) {
          index_->Insert(key, key_len, payload, kPayLen);
        } else if constexpr (kHasUpsert) {
          index_->Upsert(key, key_len, payload, kPayLen);
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kUpdateRelevant:
        if constexpr (kHasWrite) {
          index_->Write(key, key_len, payload, kPayLen);
        } else if constexpr (kHasUpdate) {
          index_->Update(key, key_len, payload, kPayLen);
        } else {
          ThrowUnsupported(type);
        }
        break;
      case kDelete:
        if constexpr (kHasDelete) {
          index_->Delete(key, key_len);
        } else {
          ThrowUnsupported(type);
        }
        break;
      [[unlikely]] default:
        throw std::runtime_error{"ERROR: an undefined operation is about to be executed."};
    }

    return count;
  }

  /**
   * @brief Do nothing after executing operations.
   *
   */
  void
  PostProcess() noexcept
  {
  }

  /**
   * @brief Clean up the target index for the current worker thread.
   *
   */
  void
  TearDownForWorker()
  {
    if constexpr (index::HasTearDown<Target>()) {
      index_->TearDown();
    }
  }

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Construct the target index with the initial data of a workload.
   *
   * If bulkloading is not used, records are inserted in a random order, because
   * inserts in ascending order of keys result in different structures of
   * indexes. Workloads can keep the order (see `kKeepsInitOrder`).
   *
   * @param op_engine An operation engine that provides initial data.
   * @param thread_num The number of threads for initialization.
   * @param use_bulkload A flag for using bulkloading if possible.
   * @param seed A random seed for the order of inserts.
   * @param policy A policy to pin threads inserting initial data (bulkloading
   * threads are managed by the target itself).
   * @throw std::runtime_error if the target cannot insert initial data.
   * @throw Any exception thrown by worker threads (rethrown after all of them
   * have finished).
   */
  void
  Construct(  //
      const OPEngine& op_engine,
      const size_t thread_num,
      const bool use_bulkload,
      const size_t seed,
      const thread::AffinityPolicy policy)
  {
    const auto& entries = op_engine.CreateInitData(thread_num);
    if (entries.empty()) return;

    if constexpr (index::HasBulkload<Target, Key, Payload>()) {
      if (use_bulkload) {
        index_->Bulkload(entries, thread_num);
        return;
      }
    }

    if (!IsSupported(kInsertRelevant)) {
      // check here to report the reason instead of an unsupported operation
      throw std::runtime_error{"The target index cannot insert initial data."};
    }
    // invert the seed to make the order independent of permutations in workloads
    const random::Permutation<size_t> perm{0, entries.size() - 1, ~seed};
    const auto gen = [&entries, &perm](const size_t i) {
      const auto& [key, payload, key_len] = entries[OPEngine::kKeepsInitOrder ? i : perm(i)];
      return std::pair{kInsertRelevant, Operation{key, key_len, payload, 0}};
    };
    const auto cnt = benchmark::ExecuteInParallel(*this, entries.size(), thread_num, gen, policy);
    if (cnt != entries.size()) {
      throw std::runtime_error{"Failed to insert some of the initial data."};
    }
  }

  /**
   * @retval 1st: The used size of the target index in bytes.
   * @retval 2nd: The allocated size of the target index in bytes.
   */
  auto
  MemoryUsage()  //
      -> std::pair<size_t, size_t>
  {
    if constexpr (index::HasMemoryUsage<Target>()) {
      return index_->MemoryUsage();
    } else {
      throw std::runtime_error{"The memory usage operation is not implemented."};
    }
  }

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A flag for indicating the target has a read operation.
  static constexpr bool kHasRead = index::HasReadWithBuf<Target, Key, Payload>();

  /// @brief A flag for indicating the target has a scan operation.
  static constexpr bool kHasScan = index::HasScan<Target, Key, Payload>();

  /// @brief A flag for indicating the target has a backward scan operation.
  static constexpr bool kHasScanBackward = index::HasScanBackward<Target, Key, Payload>();

  /// @brief A flag for indicating the target has a write operation.
  static constexpr bool kHasWrite = index::HasWriteWithBuf<Target, Key, Payload>();

  /// @brief A flag for indicating the target has an upsert operation.
  static constexpr bool kHasUpsert = index::HasUpsertWithBuf<Target, Key, Payload>();

  /// @brief A flag for indicating the target has an insert operation.
  static constexpr bool kHasInsert = index::HasInsertWithBuf<Target, Key, Payload>();

  /// @brief A flag for indicating the target has an update operation.
  static constexpr bool kHasUpdate = index::HasUpdateWithBuf<Target, Key, Payload>();

  /// @brief A flag for indicating the target has a delete operation.
  static constexpr bool kHasDelete = index::HasDeleteWithBuf<Target, Key, Payload>();

  /// @brief A flag for indicating the target can fall back to shared locks.
  static constexpr bool kHasMaxRetry = requires(
      typename Target::Builder& builder, size_t max_retry) { builder.SetMaxRetry(max_retry); };

  /*##########################################################################*
   * Internal type aliases
   *##########################################################################*/

  /// @brief A begin key with its length and closed flag (from the head if empty).
  using ScanKey = std::optional<std::tuple<Key, size_t, bool>>;

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param page_size A page size (ignored if the target does not receive it).
   * @param max_retry The maximum number of retries before falling back to
   * shared locks (ignored if the target does not receive it).
   * @return A target implementation.
   */
  static auto
  CreateTarget(  //
      [[maybe_unused]] const size_t page_size,
      [[maybe_unused]] const std::optional<size_t> max_retry)  //
      -> std::unique_ptr<Target>
  {
    if constexpr (kHasPageSize && kHasMaxRetry) {
      typename Target::Builder builder{};
      builder.SetPageSize(page_size);
      if (max_retry) {
        builder.SetMaxRetry(*max_retry);
      }
      return builder.Build();
    } else if constexpr (kHasPageSize) {
      return std::make_unique<Target>(page_size);
    } else {
      return std::make_unique<Target>();
    }
  }

  /**
   * @brief Throw an exception for an unsupported operation.
   *
   * @param type The type of the operation.
   */
  [[noreturn]]
  static void
  ThrowUnsupported(  //
      const OPType type)
  {
    throw std::runtime_error{"Unsupported operation: " + std::string{kOPNames[type].key}};
  }

  /**
   * @brief Perform a range scan, passing a limit if the target accepts it.
   *
   * Some wrappers read records in batches, so the limit avoids reading
   * records that are never used.
   *
   * @param begin_key A begin key (scan from the head if empty).
   * @param limit The maximum number of records to be read.
   * @return An iterator of scanned records.
   */
  auto
  Scan(  //
      const ScanKey& begin_key,
      const size_t limit)
  {
    if constexpr (requires { index_->Scan(begin_key, std::nullopt, limit); }) {
      return index_->Scan(begin_key, std::nullopt, limit);
    } else {
      return index_->Scan(begin_key);
    }
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A target implementation.
  std::unique_ptr<Target> index_{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_INDEX_HPP_
