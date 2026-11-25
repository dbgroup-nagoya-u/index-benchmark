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

#ifndef INDEX_BENCHMARK_WORKLOAD_ZIPF_WORKLOAD_HPP_
#define INDEX_BENCHMARK_WORKLOAD_ZIPF_WORKLOAD_HPP_

// C++ standard libraries
#include <chrono>
#include <cstddef>
#include <memory>
#include <random>
#include <tuple>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// external C++ libraries
#include <dbgroup/random/zipf.hpp>

// local sources
#include "common.hpp"
#include "workload/key_space.hpp"
#include "workload/operation_selector.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A class for generating operations with Zipf-distributed keys.
 *
 * @tparam Key A class of keys.
 */
template <class Key>
class ZipfWorkload
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Zipf = dbgroup::random::ApproxZipfDistribution<size_t>;
  using KeySpace = dbgroup::index_bench::KeySpace<Key>;

 public:
  /*##########################################################################*
   * Public types
   *##########################################################################*/

  /// @brief A class of keys.
  using Key_t = Key;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  ZipfWorkload() = default;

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

  ZipfWorkload(ZipfWorkload&&) noexcept = default;
  auto operator=(ZipfWorkload&&) noexcept -> ZipfWorkload& = default;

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
   * @retval true if the worker thread has the next operation.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto
  HasNext(                                            //
      [[maybe_unused]] const size_t thread_id) const  //
      -> bool
  {
    using Clock = std::chrono::high_resolution_clock;

    const auto now = Clock::now();
    thread_local Clock::time_point end_time{now + phases_[phase_id].duration};
    for (; now > end_time; end_time += phases_[phase_id].duration) {
      if (++phase_id >= phases_.size()) return false;
    }
    return true;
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
    return phases_[phase_id].op_selector.Select(thread_id, rand_eng);
  }

  /**
   * @param rand_eng A random engine.
   * @return The arguments of the next operation.
   */
  [[nodiscard]]
  auto
  GetOps(                               //
      std::mt19937_64& rand_eng) const  //
      -> std::tuple<Key, size_t, Payload, size_t>
  {
    const auto& phase = phases_[phase_id];
    auto pos = phase.begin_pos + phase.zipf(rand_eng);
    if (pos >= rec_num_) {
      pos -= rec_num_;
    }
    const auto id = keys_->GetMappedPos(pos);
    const auto& [key, key_len] = keys_->GetKey(id);
    return {key, key_len, id, phase.scan_size};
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
    std::chrono::seconds duration{};

    /// @brief A selector of operation types.
    OPSelector op_selector{};

    /// @brief The number of records read by each scan.
    size_t scan_size{};

    /// @brief The position of the hottest key.
    size_t begin_pos{};

    /// @brief A Zipf distribution for selecting keys.
    Zipf zipf{};
  };

  /// @brief Parameters for initializing an index.
  struct InitParameter {
    /// @brief A flag for using all the cores for initialization.
    bool use_all_cores{};

    /// @brief A flag for using bulkloading if possible.
    bool use_bulkload{};
  };

  /*##########################################################################*
   * Internal static variables
   *##########################################################################*/

  /// @brief The current phase of each worker thread.
  static inline thread_local size_t phase_id{};  // NOLINT

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The phases of this workload.
  std::vector<Phase> phases_{};

  /// @brief Parameters for initializing an index.
  InitParameter init_{};

  /// @brief A key space for this workload.
  std::unique_ptr<KeySpace> keys_{};

  /// @brief The number of keys.
  size_t rec_num_{};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_WORKLOAD_ZIPF_WORKLOAD_HPP_
