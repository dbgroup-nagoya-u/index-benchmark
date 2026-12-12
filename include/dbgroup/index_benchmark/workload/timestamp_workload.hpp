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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_TIMESTAMP_WORKLOAD_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_TIMESTAMP_WORKLOAD_HPP_

// C++ standard libraries
#include <chrono>
#include <cstddef>
#include <random>
#include <tuple>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>
#ifdef INDEX_BENCH_USE_RDTSCP
#include <x86intrin.h>
#endif

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/init_parameter.hpp"
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for generating operations with timestamps as keys.
 *
 */
class TimestampWorkload
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Key = UIntKey;
  using Clock = std::chrono::high_resolution_clock;

 public:
  /*##########################################################################*
   * Public types
   *##########################################################################*/

  /// @brief A class of keys.
  using Key_t = Key;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  TimestampWorkload() = default;

  /**
   * @param workload A workload configuration.
   * @param worker_num The number of worker threads.
   */
  TimestampWorkload(  //
      const YAML::Node& workload,
      size_t worker_num);

  TimestampWorkload(const TimestampWorkload&) = default;
  TimestampWorkload(TimestampWorkload&&) = default;

  auto operator=(const TimestampWorkload&) -> TimestampWorkload& = default;
  auto operator=(TimestampWorkload&&) -> TimestampWorkload& = default;

  /*##########################################################################*
   * Public destructor
   *##########################################################################*/

  ~TimestampWorkload() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @param thread_id The ID of a worker thread.
   * @retval true if the worker thread has the next operation.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto
  HasNext(                                                     //
      [[maybe_unused]] const size_t thread_id) const noexcept  //
      -> bool
  {
    thread_local const Clock::time_point end_time = Clock::now() + duration_;
    return Clock::now() < end_time;
  }

  /**
   * @param thread_id The ID of a worker thread.
   * @param rand_eng A random engine.
   * @return The type of the next operation.
   */
  [[nodiscard]]
  auto
  GetType(  //
      const size_t thread_id,
      std::mt19937_64& rand_eng) const  //
      -> OPType
  {
    return op_selector_.Select(thread_id, rand_eng);
  }

  /**
   * @param rand_eng A random engine.
   * @return The arguments of the next operation.
   */
  [[nodiscard]]
  auto
  GetOps(                                                         //
      [[maybe_unused]] std::mt19937_64& rand_eng) const noexcept  //
      -> std::tuple<Key, size_t, Payload, size_t>
  {
    // use raw timestamps as payloads to keep their MSB unset (see `Payload`)
    const auto ts = Now();
    return {reverse_ ^ ts, sizeof(Key), ts, scan_size_};
  }

  /**
   * @return The operation types used in this workload.
   */
  [[nodiscard]]
  auto
  GetOPTypes() const  //
      -> std::vector<OPType>
  {
    return op_selector_.GetOPTypes();
  }

  /**
   * @brief Create initial entries with past timestamps at regular intervals.
   *
   * The last entry has the timestamp of one interval before the current one, so
   * that the initial entries precede the ones inserted during measurement.
   *
   * @retval 1st: The number of threads for initialization.
   * @retval 2nd: A flag for using bulkloading if possible.
   * @retval 3rd: Initial entries (key, payload, and key length) sorted by keys.
   */
  [[nodiscard]]
  auto CreateInitData() const  //
      -> std::tuple<size_t, bool, std::vector<std::tuple<Key, Payload, size_t>>>;

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @return The current timestamp (TSC cycles if RDTSCP is used).
   */
  [[nodiscard]]
  static auto
  Now() noexcept  //
      -> Key
  {
#ifdef INDEX_BENCH_USE_RDTSCP
    unsigned int aux{};
    return static_cast<Key>(__rdtscp(&aux));
#else
    return static_cast<Key>(Clock::now().time_since_epoch().count());
#endif
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The duration for executing operations.
  std::chrono::seconds duration_{};

  /// @brief A selector of operation types.
  OPSelector op_selector_{};

  /// @brief A mask for reversing the order of timestamps.
  Key reverse_{};

  /// @brief The number of records read by each scan.
  size_t scan_size_{};

  /// @brief Parameters for initializing an index.
  InitParameter init_{};

  /// @brief The number of initial entries.
  size_t init_num_{};

  /// @brief The interval between the timestamps of initial entries.
  Key interval_{1};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_TIMESTAMP_WORKLOAD_HPP_
