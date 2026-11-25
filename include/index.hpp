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

#ifndef INDEX_BENCHMARK_INDEX_HPP_
#define INDEX_BENCHMARK_INDEX_HPP_

// C++ standard libraries
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

// external C++ libraries
#include <dbgroup/index/concepts.hpp>
#include <dbgroup/index/utility.hpp>

// local sources
#include "common.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for dealing with target indexes.
 *
 * @tparam Implementation A thread-safe index implementation.
 * @tparam OPEngine A class for generating index operations.
 */
template <template <class K, class V, class... Others> class Implementation, class OPEngine>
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

  Index() = default;

  Index(Index&&) noexcept = default;
  auto operator=(Index&&) noexcept -> Index& = default;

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
  IsSupported(            //
      const OPType type)  //
      -> bool
  {
    constexpr auto kHasRead = index::HasReadWithBuf<Target, Key, Payload>();
    constexpr auto kHasScan = index::HasScan<Target, Key, Payload>();
    constexpr auto kHasWrite = index::HasWriteWithBuf<Target, Key, Payload>();
    constexpr auto kHasUpsert = index::HasUpsertWithBuf<Target, Key, Payload>();
    constexpr auto kHasInsert = index::HasInsertWithBuf<Target, Key, Payload>();
    constexpr auto kHasUpdate = index::HasUpdateWithBuf<Target, Key, Payload>();
    constexpr auto kHasDelete = index::HasDeleteWithBuf<Target, Key, Payload>();

    switch (type) {
      case kRead:
        return kHasRead;
      case kScan:
      case kScanLatest:
        return kHasScan;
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
      case kDeleteAndInsert:
        return kHasInsert && kHasDelete;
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
  CanReportMemoryUsage()  //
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
  PreProcess()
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
        if constexpr (index::HasReadWithBuf<Target, Key, Payload>()) {
          typename Target::PayloadBuf buf{};
          index_->Read(key, key_len, &buf);
        } else {
          throw std::runtime_error{"The read operation is not implemented."};
        }
        break;
      case kScan:
        if constexpr (index::HasScan<Target, Key, Payload>()) {
          count = 0;
          for (auto&& iter = Scan(std::make_tuple(key, key_len, kClosed), scan_size);  //
               iter && count < scan_size;                                              //
               ++iter, ++count) {
            // do nothing
          }
        } else {
          throw std::runtime_error{"The scan operation is not implemented."};
        }
        break;
      case kScanLatest:
        if constexpr (index::HasScan<Target, Key, Payload>()) {
          count = 0;
          for (auto&& iter = Scan(std::nullopt, scan_size); iter && count < scan_size;
               ++iter, ++count) {
            // do nothing
          }
        } else {
          throw std::runtime_error{"The scan (w/o keys) operation is not implemented."};
        }
        break;
      case kWrite:
        if constexpr (index::HasWriteWithBuf<Target, Key, Payload>()) {
          index_->Write(key, key_len, payload, kPayLen);
        } else {
          throw std::runtime_error{"The write operation is not implemented."};
        }
        break;
      case kUpsert:
        if constexpr (index::HasUpsertWithBuf<Target, Key, Payload>()) {
          index_->Upsert(key, key_len, payload, kPayLen);
        } else {
          throw std::runtime_error{"The upsert operation is not implemented."};
        }
        break;
      case kInsert:
        if constexpr (index::HasInsertWithBuf<Target, Key, Payload>()) {
          index_->Insert(key, key_len, payload, kPayLen);
        } else {
          throw std::runtime_error{"The insert operation is not implemented."};
        }
        break;
      case kUpdate:
        if constexpr (index::HasUpdateWithBuf<Target, Key, Payload>()) {
          index_->Update(key, key_len, payload, kPayLen);
        } else {
          throw std::runtime_error{"The update operation is not implemented."};
        }
        break;
      case kInsertRelevant:
        if constexpr (index::HasWriteWithBuf<Target, Key, Payload>()) {
          index_->Write(key, key_len, payload, kPayLen);
        } else if constexpr (index::HasInsertWithBuf<Target, Key, Payload>()) {
          index_->Insert(key, key_len, payload, kPayLen);
        } else if constexpr (index::HasUpsertWithBuf<Target, Key, Payload>()) {
          index_->Upsert(key, key_len, payload, kPayLen);
        } else {
          throw std::runtime_error{"There are no insert relevant operations."};
        }
        break;
      case kUpdateRelevant:
        if constexpr (index::HasWriteWithBuf<Target, Key, Payload>()) {
          index_->Write(key, key_len, payload, kPayLen);
        } else if constexpr (index::HasUpdateWithBuf<Target, Key, Payload>()) {
          index_->Update(key, key_len, payload, kPayLen);
        } else {
          throw std::runtime_error{"There are no update relevant operations."};
        }
        break;
      case kDelete:
        if constexpr (index::HasDeleteWithBuf<Target, Key, Payload>()) {
          index_->Delete(key, key_len);
        } else {
          throw std::runtime_error{"The delete operation is not implemented."};
        }
        break;
      case kDeleteAndInsert:
        if constexpr (index::HasInsertWithBuf<Target, Key, Payload>()
                      && index::HasDeleteWithBuf<Target, Key, Payload>()) {
          index_->Delete(key, key_len);
          index_->Insert(key, key_len, payload, kPayLen);
        } else {
          throw std::runtime_error{"The insert/delete operations are not implemented."};
        }
        break;
      default:
        throw std::runtime_error{"ERROR: an undefined operation is about to be executed."};
    }

    return count;
  }

  /**
   * @brief Do nothing after executing operations.
   *
   */
  void
  PostProcess()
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
   * @param op_engine An operation engine that provides initial data.
   */
  void
  Construct(  //
      const OPEngine& op_engine)
  {
    const auto& [worker_num, use_bulkload, entries] = op_engine.CreateInitData();
    if constexpr (index::HasBulkload<Target, Key, Payload>()) {
      if (use_bulkload) {
        index_->Bulkload(entries, worker_num);
        return;
      }
    }
    if (entries.empty()) return;
    if (!IsSupported(kInsertRelevant)) {
      // check here because exceptions in worker threads terminate the process
      throw std::runtime_error{"The target index cannot insert initial data."};
    }

    std::vector<std::thread> threads{};
    threads.reserve(worker_num);
    for (size_t id = 0, begin_pos = 0; id < worker_num; ++id) {
      const auto n = (entries.size() + id) / worker_num;
      threads.emplace_back(
          [&](const size_t pos, const size_t num) {
            // lambda function to insert key-value pairs in a certain thread
            SetUpForWorker();
            for (size_t i = 0; i < num; ++i) {
              const auto& [key, payload, key_len] = entries[pos + i];
              const Operation op{key, key_len, payload, 0};
              Execute(kInsertRelevant, op);
            }
            TearDownForWorker();
          },
          begin_pos, n);
      begin_pos += n;
    }
    for (auto&& t : threads) {
      t.join();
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
   * Internal type aliases
   *##########################################################################*/

  /// @brief A begin key with its length and closed flag (from the head if empty).
  using ScanKey = std::optional<std::tuple<Key, size_t, bool>>;

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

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
  std::unique_ptr<Target> index_{std::make_unique<Target>()};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_INDEX_HPP_
