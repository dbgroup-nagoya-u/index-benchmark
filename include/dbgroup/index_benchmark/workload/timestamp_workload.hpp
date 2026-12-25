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
#include <memory>
#include <tuple>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>
#ifdef INDEX_BENCH_USE_RDTSCP
#include <x86intrin.h>
#endif

// our libraries
#include <dbgroup/benchmark/phase_schedule.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"
#include "dbgroup/index_benchmark/workload/scan_size_selector.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for generating operations with timestamps as keys.
 *
 * A workload consists of a list of phases in `operations`, but a single phase
 * may be given as a map.
 */
class TimestampWorkload
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Key = UIntKey;
  using Clock = std::chrono::high_resolution_clock;
  using PhaseSchedule = dbgroup::benchmark::PhaseSchedule;
  using PhaseTracker = dbgroup::benchmark::PhaseTracker;

 public:
  /*##########################################################################*
   * Public types
   *##########################################################################*/

  /// @brief A class of keys.
  using Key_t = Key;

  /**
   * @brief The state of each worker thread in this workload.
   *
   */
  struct ThreadState {
    /// @brief The ID of a worker thread.
    size_t thread_id{};

    /// @brief A tracker of the current phase shared among worker threads.
    PhaseTracker tracker;

    /// @brief The phase of the next operation.
    size_t phase{};
  };

  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief A flag for inserting initial entries in order of their timestamps.
  static constexpr bool kKeepsInitOrder = true;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param workload A workload configuration.
   * @param worker_num The number of worker threads.
   */
  TimestampWorkload(  //
      const YAML::Node& workload,
      size_t worker_num);

  TimestampWorkload(TimestampWorkload&&) = default;
  auto operator=(TimestampWorkload&&) -> TimestampWorkload& = default;

  // disable copying
  TimestampWorkload(const TimestampWorkload&) = delete;
  auto operator=(const TimestampWorkload&) -> TimestampWorkload& = delete;

  /*##########################################################################*
   * Public destructor
   *##########################################################################*/

  ~TimestampWorkload() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @param thread_id The ID of a worker thread.
   * @return The initial state of the worker thread.
   */
  [[nodiscard]]
  auto
  CreateThreadState(                 //
      const size_t thread_id) const  //
      -> ThreadState
  {
    return {thread_id, PhaseTracker{*schedule_}};
  }

  /**
   * @param state The state of a worker thread.
   * @retval true if the worker thread has the next operation.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto
  HasNext(                       //
      ThreadState& state) const  //
      -> bool
  {
    state.phase = state.tracker.GetPhase();
    return state.phase < phases_.size();
  }

  /**
   * @param state The state of a worker thread.
   * @return The phase of the next operation.
   */
  [[nodiscard]]
  static constexpr auto
  GetPhase(                               //
      const ThreadState& state) noexcept  //
      -> size_t
  {
    return state.phase;
  }

  /**
   * @param state The state of a worker thread.
   * @param rand_eng A random engine.
   * @return The type of the next operation.
   */
  [[nodiscard]]
  auto
  GetType(  //
      const ThreadState& state,
      RandEngine& rand_eng) const  //
      -> OPType
  {
    return phases_[state.phase].op_selector.Select(state.thread_id, rand_eng);
  }

  /**
   * @param state The state of a worker thread.
   * @param rand_eng A random engine.
   * @return The arguments of the next operation.
   */
  [[nodiscard]]
  auto
  GetOps(  //
      const ThreadState& state,
      RandEngine& rand_eng) const  //
      -> std::tuple<Key, size_t, Payload, size_t>
  {
    // use raw timestamps as payloads to keep their MSB unset (see `Payload`)
    const auto ts = Now();
    return {reverse_ ^ ts, sizeof(Key), ts, phases_[state.phase].scan_size(rand_eng)};
  }

  /**
   * @brief Restart the phases of this workload for a new benchmark run.
   *
   */
  void Reset();

  /**
   * @return The number of warm-up phases excluded from overall results.
   */
  [[nodiscard]]
  constexpr auto
  GetWarmUpPhaseNum() const noexcept  //
      -> size_t
  {
    return warm_up_phase_num_;
  }

  /**
   * @return The operation types used in this workload.
   */
  [[nodiscard]]
  auto GetOPTypes() const  //
      -> std::vector<OPType>;

  /**
   * @brief Create initial entries with past timestamps at regular intervals.
   *
   * The last entry has the timestamp of one interval before the current one, so
   * that the initial entries precede the ones inserted during measurement.
   *
   * @param thread_num The number of threads for creating entries (unused).
   * @return Initial entries (key, payload, and key length) sorted by keys.
   */
  [[nodiscard]]
  auto CreateInitData(          //
      size_t thread_num) const  //
      -> std::vector<std::tuple<Key, Payload, size_t>>;

 private:
  /*##########################################################################*
   * Internal types
   *##########################################################################*/

  /// @brief Parameters for each phase of a workload.
  struct Phase {
    /// @brief The duration of this phase.
    std::chrono::nanoseconds duration{};

    /// @brief A selector of operation types.
    OPSelector op_selector;

    /// @brief A selector of the number of records read by each scan.
    ScanSizeSelector scan_size;
  };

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

  /// @brief A mask for reversing the order of timestamps.
  Key reverse_{};

  /// @brief The phases of this workload.
  std::vector<Phase> phases_{};

  /// @brief A schedule of the phases shared among worker threads.
  std::unique_ptr<PhaseSchedule> schedule_{};

  /// @brief The number of warm-up phases excluded from overall results.
  size_t warm_up_phase_num_{};

  /// @brief The number of initial entries.
  size_t init_num_{};

  /// @brief The interval between the timestamps of initial entries.
  Key interval_{1};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_TIMESTAMP_WORKLOAD_HPP_
