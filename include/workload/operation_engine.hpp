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

#ifndef INDEX_BENCHMARK_WORKLOAD_OPERATION_ENGINE_HPP
#define INDEX_BENCHMARK_WORKLOAD_OPERATION_ENGINE_HPP

// C++ standard libraries
#include <cstddef>
#include <random>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

// local sources
#include "common.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for generating index operations for benchmarking.
 *
 * @tparam Workload A class of workloads.
 */
template <class Workload>
class OperationEngine
{
 public:
  /*##########################################################################*
   * Public types
   *##########################################################################*/

  /// @brief A class of keys.
  using Key = Workload::Key_t;

  /// @brief A class of operation types.
  using OPType = dbgroup::index_bench::OPType;

  /// @brief A class of operation arguments (key, length, payload, scan size).
  using Operation = std::tuple<Key, size_t, Payload, size_t>;

  /**
   * @brief A class for iterating an operation queue.
   *
   * @note Our benchmark template requires this type.
   */
  class OPIter
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    OPIter() = default;

    /**
     * @param thread_id The ID of a worker thread.
     * @param rand_seed A random seed for generating operations.
     * @param workload A workload for generating operations.
     */
    OPIter(  //
        const size_t thread_id,
        const size_t rand_seed,
        const Workload* workload)
        : thread_id_{thread_id}
        , rand_{rand_seed}
        , workload_{workload}
    {
    }

    OPIter(OPIter&&) noexcept = default;
    auto operator=(OPIter&&) noexcept -> OPIter& = default;

    // forbit copying
    OPIter(const OPIter&) = delete;
    auto operator=(const OPIter& obj) -> OPIter& = delete;

    /*########################################################################*
     * Public destructor
     *########################################################################*/

    ~OPIter() = default;

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @retval true if this iterator has other operations.
     * @retval false otherwise.
     */
    [[nodiscard]]
    explicit
    operator bool() const
    {
      return workload_->HasNext(thread_id_);
    }

    /**
     * @retval 1st: The current operation type.
     * @retval 2nd: Operation arguments.
     */
    [[nodiscard]]
    auto
    operator*()  //
        -> std::pair<OPType, Operation>
    {
      return {workload_->GetType(thread_id_, rand_), workload_->GetOps(rand_)};
    }

    /**
     * @brief Advance this iterator.
     *
     * @return Oneself.
     */
    constexpr auto
    operator++()  //
        -> OPIter&
    {
      return *this;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The ID of a worker thread.
    size_t thread_id_{};

    /// @brief A random engine for generating operations.
    std::mt19937_64 rand_{std::random_device{}()};

    /// @brief A workload for generating operations.
    const Workload* workload_{};
  };

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  OperationEngine() = default;

  /**
   * @param workload A workload for generating operations.
   */
  explicit OperationEngine(  //
      Workload workload)
      : workload_{std::move(workload)}
  {
  }

  OperationEngine(OperationEngine&&) noexcept = default;
  auto operator=(OperationEngine&&) noexcept -> OperationEngine& = default;

  // disable copying
  OperationEngine(const OperationEngine&) = delete;
  auto operator=(const OperationEngine&) -> OperationEngine& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~OperationEngine() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @param e An operation type.
   * @return The name of the given operation type.
   */
  static constexpr auto
  EnumToString(        //
      const OPType e)  //
      -> std::string_view
  {
    switch (e) {
      case kRead:
        return "Read";
      case kScan:
        return "Scan";
      case kScanLatest:
        return "ScanLatest";
      case kWrite:
        return "Write";
      case kUpsert:
        return "Upsert";
      case kInsert:
        return "Insert";
      case kUpdate:
        return "Update";
      case kInsertRelevant:
        return "Insert";
      case kUpdateRelevant:
        return "Update";
      case kDelete:
        return "Delete";
      case kDeleteAndInsert:
        return "Del&Ins";
      default:
        throw std::runtime_error{"Found the unkown operation type."};
    }
  }

  /**
   * @param thread_id The ID of a worker thread.
   * @param rand_seed A random seed for generating operations.
   * @return An iterator of operations for the worker thread.
   */
  [[nodiscard]]
  auto
  GetOPIter(  //
      const size_t thread_id,
      const size_t rand_seed) const  //
      -> OPIter
  {
    return OPIter{thread_id, rand_seed, &workload_};
  }

  /**
   * @return The operation types used in the workload.
   */
  [[nodiscard]]
  auto
  GetOPTypes() const  //
      -> std::vector<OPType>
  {
    return workload_.GetOPTypes();
  }

  /**
   * @retval 1st: The number of threads for initialization.
   * @retval 2nd: A flag for using bulkloading if possible.
   * @retval 3rd: Initial entries (key, payload, and key length).
   */
  [[nodiscard]]
  auto
  CreateInitData() const  //
      -> std::tuple<size_t, bool, std::vector<std::tuple<Key, Payload, size_t>>>
  {
    return workload_.CreateInitData();
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A workload for generating operations.
  Workload workload_{};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_WORKLOAD_OPERATION_ENGINE_HPP
