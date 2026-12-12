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
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <variant>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/benchmark/acknowledged_counter.hpp>
#include <dbgroup/benchmark/phase_schedule.hpp>
#include <dbgroup/random/key_selector.hpp>
#include <dbgroup/random/permutation.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/init_parameter.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"
#include "dbgroup/index_benchmark/workload/scan_size_selector.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for generating operations with Zipf-distributed keys.
 *
 * A workload consists of a list of phases in `operations`, but a single phase
 * may be given as a map. Insert operations (i.e., `insert` and
 * `insert_relevant`) add new records with sequential IDs up to
 * `dataset.max_num`, and the other operations choose existing records by
 * `key_distribution` of each phase, as YCSB-D/E do. Record IDs are mapped to
 * the positions of sorted keys as is if `dataset.has_locality` is true, or
 * scattered by a permutation otherwise.
 *
 * @tparam Key A class of keys.
 */
template <class Key>
class ZipfWorkload
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using ZipfianKeySelector = dbgroup::random::ZipfianKeySelector;
  using ScrambledZipfianKeySelector = dbgroup::random::ScrambledZipfianKeySelector;
  using LatestKeySelector = dbgroup::random::LatestKeySelector;
  using KeySelector = std::variant<  //
      ZipfianKeySelector,
      ScrambledZipfianKeySelector,
      LatestKeySelector>;
  using AcknowledgedCounter = dbgroup::benchmark::AcknowledgedCounter;
  using Permutation = dbgroup::random::Permutation<size_t>;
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

    /// @brief The ID of a record being inserted (empty for other operations).
    std::optional<uint64_t> new_id{};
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
   * @brief Select the type of the next operation.
   *
   * If an insert operation is selected, this function also issues the ID of a
   * new record.
   *
   * @param state The state of a worker thread.
   * @param rand_eng A random engine.
   * @return The type of the next operation.
   * @throw std::runtime_error if no IDs remain for insert operations.
   */
  [[nodiscard]]
  auto
  GetType(  //
      ThreadState& state,
      RandEngine& rand_eng) const  //
      -> OPType
  {
    const auto type = phases_[state.phase].op_selector.Select(state.thread_id, rand_eng);
    if (IsInsert(type)) {
      state.new_id = counter_->Issue(state.thread_id);
      if (!state.new_id.has_value()) [[unlikely]] {
        throw std::runtime_error{"No keys remain for insertion; increase `dataset.max_num`."};
      }
    }
    return type;
  }

  /**
   * @param state The state of a worker thread.
   * @param rand_eng A random engine.
   * @return The arguments of the next operation.
   * @note This function must be called after `GetType` for the same operation.
   */
  [[nodiscard]]
  auto
  GetOps(  //
      ThreadState& state,
      RandEngine& rand_eng) const  //
      -> std::tuple<Key, size_t, Payload, size_t>
  {
    const auto& phase = phases_[state.phase];
    const auto id = state.new_id.has_value() ? *state.new_id : SelectID(state, phase, rand_eng);
    const auto pos = key_perm_ ? (*key_perm_)(id) : id;
    const auto& [key, key_len] = keys_->GetKey(pos);
    return {key, key_len, pos, phase.scan_size(rand_eng)};
  }

  /**
   * @brief Acknowledge an inserted record after executing an operation.
   *
   * @param state The state of a worker thread.
   */
  void
  Complete(                      //
      ThreadState& state) const  //
  {
    if (!state.new_id.has_value()) return;
    counter_->Acknowledge(state.thread_id, *state.new_id);
    state.new_id.reset();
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

    /// @brief A selector of the number of records read by each scan.
    ScanSizeSelector scan_size;

    /// @brief A selector of record IDs according to (scrambled) Zipf's law or
    /// the latest distribution.
    KeySelector key_selector;
  };

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param type An operation type.
   * @retval true if the operation inserts a new record.
   * @retval false otherwise.
   */
  [[nodiscard]]
  static constexpr auto
  IsInsert(                        //
      const OPType type) noexcept  //
      -> bool
  {
    return type == kInsert || type == kInsertRelevant;
  }

  /**
   * @param state The state of a worker thread.
   * @param phase The current phase.
   * @param rand_eng A random engine.
   * @return The ID of an existing record.
   */
  [[nodiscard]]
  auto
  SelectID(  //
      const ThreadState& state,
      const Phase& phase,
      RandEngine& rand_eng) const  //
      -> uint64_t
  {
    const auto count = counter_ ? counter_->GetCount(state.thread_id) : init_num_;
    const auto select = [&rand_eng, count](const auto& selector) -> uint64_t {
      if constexpr (std::is_same_v<std::decay_t<decltype(selector)>, ZipfianKeySelector>) {
        // choose again if a record has not been inserted (never for static datasets)
        while (true) {
          if (const auto id = selector(rand_eng); id < count) return id;
        }
      } else {
        return selector(rand_eng, count);
      }
    };
    return std::visit(select, phase.key_selector);
  }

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

  /// @brief The number of worker threads.
  size_t worker_num_{};

  /// @brief The number of initial records.
  size_t init_num_{};

  /// @brief The maximum number of records including inserted ones.
  size_t max_num_{};

  /// @brief A counter for issuing the IDs of new records (empty without inserts).
  std::unique_ptr<AcknowledgedCounter> counter_{};

  /// @brief A permutation from record IDs to key positions (empty if keys have
  /// locality).
  std::optional<Permutation> key_perm_{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_ZIPF_WORKLOAD_HPP_
