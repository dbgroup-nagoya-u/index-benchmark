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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_ZIPF_WORKLOAD_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_ZIPF_WORKLOAD_HPP_

// C++ standard libraries
#include <chrono>
#include <cstddef>
#include <memory>
#include <tuple>
#include <variant>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/benchmark/phase_schedule.hpp>
#include <dbgroup/random/key_selector.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/init_parameter.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for generating operations with Zipf-distributed keys.
 *
 * A workload consists of a list of phases in `operations`, but a single phase
 * may be given as a map.
 *
 * @tparam Key A class of keys.
 */
template <class Key>
class ZipfWorkload
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using KeySelector = std::variant<  //
      dbgroup::random::ZipfianKeySelector,
      dbgroup::random::ScrambledZipfianKeySelector>;
  using KeySpace = dbgroup::index_bench::KeySpace<Key>;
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
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param workload A workload configuration.
   * @param worker_num The number of worker threads.
   * @param seed A random seed for selecting hot spots.
   * @param keys A key space for this workload.
   */
  ZipfWorkload(  //
      const YAML::Node& workload,
      size_t worker_num,
      size_t seed,
      std::unique_ptr<KeySpace> keys);

  ZipfWorkload(ZipfWorkload&&) = default;
  auto operator=(ZipfWorkload&&) -> ZipfWorkload& = default;

  // disable copying
  ZipfWorkload(const ZipfWorkload&) = delete;
  auto operator=(const ZipfWorkload&) -> ZipfWorkload& = delete;

  /*##########################################################################*
   * Public destructor
   *##########################################################################*/

  ~ZipfWorkload() = default;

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
  static auto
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
    const auto& phase = phases_[state.phase];
    const auto select = [&rand_eng](const auto& selector) { return selector(rand_eng); };
    const auto id = std::visit(select, phase.key_selector);
    const auto& [key, key_len] = keys_->GetKey(id);
    return {key, key_len, id, phase.scan_size};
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
   * @retval 1st: The number of threads for initialization.
   * @retval 2nd: A flag for using bulkloading if possible.
   * @retval 3rd: Initial entries (key, payload, and key length).
   */
  [[nodiscard]]
  auto CreateInitData() const  //
      -> std::tuple<size_t, bool, std::vector<std::tuple<Key, Payload, size_t>>>;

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

    /// @brief The number of records read by each scan.
    size_t scan_size{};

    /// @brief A selector of keys according to Zipf's law (scrambled if keys
    /// do not have locality).
    KeySelector key_selector;
  };

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The phases of this workload.
  std::vector<Phase> phases_{};

  /// @brief A schedule of the phases shared among worker threads.
  std::unique_ptr<PhaseSchedule> schedule_{};

  /// @brief The number of warm-up phases excluded from overall results.
  size_t warm_up_phase_num_{};

  /// @brief Parameters for initializing an index.
  InitParameter init_{};

  /// @brief A key space for this workload.
  std::unique_ptr<KeySpace> keys_{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_ZIPF_WORKLOAD_HPP_
