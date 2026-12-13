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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_CONSTRUCT_DESTRUCT_WORKLOAD_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_CONSTRUCT_DESTRUCT_WORKLOAD_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <tuple>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/random/permutation.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for generating operations to construct/destruct an index.
 *
 * Records in a dataset have IDs in [0, `dataset.num`), and those in [0,
 * `initialization.num`) are inserted initially. Construct workloads insert the
 * remaining records, and destruct workloads delete the initial ones.
 *
 * @tparam Key A class of keys.
 */
template <class Key>
class ConstructDestructWorkload
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using KeySpace = dbgroup::index_bench::KeySpace<Key>;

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

    /// @brief The number of operations generated so far.
    size_t cnt{};

    /// @brief The position of the next key.
    size_t pos{};
  };

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @param workload A workload configuration.
   * @param is_construct A flag for constructing (true) or destructing (false).
   * @param worker_num The number of worker threads.
   * @param seed A random seed for shuffling keys if they have no locality.
   * @param keys A key space for this workload.
   */
  ConstructDestructWorkload(  //
      const YAML::Node& workload,
      bool is_construct,
      size_t worker_num,
      size_t seed,
      std::unique_ptr<KeySpace> keys);

  ConstructDestructWorkload(ConstructDestructWorkload&&) = default;
  auto operator=(ConstructDestructWorkload&&) -> ConstructDestructWorkload& = default;

  // disable copying
  ConstructDestructWorkload(const ConstructDestructWorkload&) = delete;
  auto operator=(const ConstructDestructWorkload&) -> ConstructDestructWorkload& = delete;

  /*##########################################################################*
   * Public destructor
   *##########################################################################*/

  ~ConstructDestructWorkload() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @param thread_id The ID of a worker thread.
   * @return The initial state of the worker thread.
   */
  [[nodiscard]]
  auto
  CreateThreadState(                          //
      const size_t thread_id) const noexcept  //
      -> ThreadState
  {
    return {thread_id, 0, GetBeginPosition(thread_id)};
  }

  /**
   * @param state The state of a worker thread.
   * @retval true if the worker thread has the next operation.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto
  HasNext(                                //
      ThreadState& state) const noexcept  //
      -> bool
  {
    return state.cnt++ < exec_nums_[state.thread_id];
  }

  /**
   * @param state The state of a worker thread.
   * @param rand_eng A random engine.
   * @return The type of the next operation.
   */
  [[nodiscard]]
  auto
  GetType(  //
      [[maybe_unused]] const ThreadState& state,
      [[maybe_unused]] RandEngine& rand_eng) const noexcept  //
      -> OPType
  {
    return op_type_;
  }

  /**
   * @param state The state of a worker thread.
   * @param rand_eng A random engine.
   * @return The arguments of the next operation.
   */
  [[nodiscard]]
  auto
  GetOps(  //
      ThreadState& state,
      [[maybe_unused]] RandEngine& rand_eng) const noexcept  //
      -> std::tuple<Key, size_t, Payload, size_t>
  {
    const auto rec_id = id_offset_ + state.pos;
    const auto key_id = perm_ ? (*perm_)(rec_id) : rec_id;
    const auto& [key, key_len] = keys_->GetKey(key_id);
    state.pos += diff_;
    return {key, key_len, key_id, 0};
  }

  /**
   * @return The operation types used in this workload.
   */
  [[nodiscard]]
  auto
  GetOPTypes() const  //
      -> std::vector<OPType>
  {
    return {op_type_};
  }

  /**
   * @param thread_num The number of threads for creating entries.
   * @return Initial entries (key, payload, and key length).
   */
  [[nodiscard]]
  auto CreateInitData(          //
      size_t thread_num) const  //
      -> std::vector<std::tuple<Key, Payload, size_t>>;

 private:
  /*##########################################################################*
   * Internal types
   *##########################################################################*/

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param thread_id The ID of a worker thread.
   * @return The first position of keys for the worker thread.
   */
  [[nodiscard]]
  auto GetBeginPosition(                //
      size_t thread_id) const noexcept  //
      -> size_t;

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The number of all the records.
  size_t rec_num_{};

  /// @brief The number of initial records.
  size_t init_num_{};

  /// @brief The first record ID processed by worker threads.
  size_t id_offset_{};

  /// @brief A flag for assigning a contiguous key range to each thread.
  bool partitioned_{};

  /// @brief A flag for processing keys in descending order.
  bool reversed_{};

  /// @brief The difference between consecutive positions.
  int32_t diff_{};

  /// @brief The type of operations.
  OPType op_type_{};

  /// @brief The number of operations for each worker thread.
  std::vector<size_t> exec_nums_{};

  /// @brief A key space for this workload.
  std::unique_ptr<KeySpace> keys_{};

  /// @brief A permutation from record IDs to key IDs (empty if not shuffled).
  std::optional<::dbgroup::random::Permutation<size_t>> perm_{};
};

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_CONSTRUCT_DESTRUCT_WORKLOAD_HPP_
