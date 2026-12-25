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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_OPERATION_ENGINE_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_OPERATION_ENGINE_HPP_

// C++ standard libraries
#include <concepts>
#include <cstddef>
#include <stdexcept>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

// local sources
#include "dbgroup/index_benchmark/common.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A concept for representing workloads with phases.
 *
 * @tparam Workload A class of workloads.
 */
template <class Workload>
concept PhasedWorkload = requires(const Workload& w, const typename Workload::ThreadState& state) {
  { w.GetPhase(state) } -> std::convertible_to<size_t>;
};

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

  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief A flag for inserting initial entries in ascending order of keys.
  static constexpr bool kKeepsInitOrder = requires { requires Workload::kKeepsInitOrder; };

  /*##########################################################################*
   * Public classes
   *##########################################################################*/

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

    /**
     * @param thread_id The ID of a worker thread.
     * @param rand_seed A random seed for generating operations.
     * @param workload A workload for generating operations.
     */
    OPIter(  //
        const size_t thread_id,
        const size_t rand_seed,
        const Workload* workload)
        : rand_{rand_seed}
        , workload_{workload}
        , state_{workload->CreateThreadState(thread_id)}
    {
    }

    OPIter(OPIter&&) = default;
    auto operator=(OPIter&&) -> OPIter& = default;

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
    operator bool()
    {
      return workload_->HasNext(state_);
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
      // a braced initializer list evaluates `GetType` before `GetOps`
      return {workload_->GetType(state_, rand_), workload_->GetOps(state_, rand_)};
    }

    /**
     * @brief Advance this iterator after executing the current operation.
     *
     * @return Oneself.
     */
    auto
    operator++()  //
        -> OPIter&
    {
      if constexpr (requires { workload_->Complete(state_); }) {
        workload_->Complete(state_);
      }
      return *this;
    }

    /**
     * @return The phase of the next operation, which is cached by `operator
     * bool` (only for workloads with phases).
     */
    [[nodiscard]]
    auto
    GetPhase() const noexcept  //
        -> size_t
      requires PhasedWorkload<Workload>
    {
      return workload_->GetPhase(state_);
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief A random engine for generating operations.
    RandEngine rand_;

    /// @brief A workload for generating operations.
    const Workload* workload_{};

    /// @brief The state of a worker thread in the workload.
    typename Workload::ThreadState state_;
  };

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param workload A workload for generating operations.
   */
  explicit OperationEngine(  //
      Workload workload)
      : workload_{std::move(workload)}
  {
  }

  OperationEngine(OperationEngine&&) = default;
  auto operator=(OperationEngine&&) -> OperationEngine& = default;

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
    if (e >= kTotalNum) throw std::runtime_error{"Found an unknown operation type."};
    return kOPNames[e].label;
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
   * @brief Prepare the workload for a new benchmark run (e.g., restart its
   * phases), which must be called before each run.
   */
  void
  Reset()
  {
    if constexpr (requires(Workload& w) { w.Reset(); }) {
      workload_.Reset();
    }
  }

  /**
   * @return The number of warm-up phases excluded from overall results (zero
   * for workloads without phases).
   */
  [[nodiscard]]
  constexpr auto
  GetWarmUpPhaseNum() const noexcept  //
      -> size_t
  {
    if constexpr (requires(const Workload& w) { w.GetWarmUpPhaseNum(); }) {
      return workload_.GetWarmUpPhaseNum();
    } else {
      return 0;
    }
  }

  /**
   * @param thread_num The number of threads for creating entries.
   * @return Initial entries (key, payload, and key length).
   */
  [[nodiscard]]
  auto
  CreateInitData(                     //
      const size_t thread_num) const  //
      -> std::vector<std::tuple<Key, Payload, size_t>>
  {
    return workload_.CreateInitData(thread_num);
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A workload for generating operations.
  Workload workload_;
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_OPERATION_ENGINE_HPP_
