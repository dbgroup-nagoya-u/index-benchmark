/*
 * Copyright 2025 Database Group, Nagoya University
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

// the corresponding header
#include "dbgroup/index_benchmark/workload/timestamp_workload.hpp"

// C++ standard libraries
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <limits>
#include <memory>
#include <stdexcept>
#include <tuple>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"
#include "dbgroup/index_benchmark/workload/scan_size_selector.hpp"

namespace dbgroup::index_bench
{
namespace
{
/*############################################################################*
 * Local constants
 *############################################################################*/

/// @brief A mask for reversing the order of timestamps (i.e., bitwise NOT).
constexpr UIntKey kReverseMask = std::numeric_limits<UIntKey>::max();

}  // namespace

/*############################################################################*
 * Constructors
 *############################################################################*/

TimestampWorkload::TimestampWorkload(  //
    const YAML::Node& workload,
    const size_t worker_num)
    : reverse_{workload["reversed"].as<bool>() ? kReverseMask : 0}
{
  const auto& operations = workload["operations"];
  const auto add_phase = [&](const YAML::Node& node) {
    phases_.emplace_back(  //
        std::chrono::seconds{node["duration"].as<size_t>()},
        OPSelector{node["ratios"], worker_num, node["per_thread"].as<bool>()},
        ScanSizeSelector{node["scan_size"]});
  };
  if (operations.IsMap()) {
    add_phase(operations);  // accept a single phase as a map
  } else {
    phases_.reserve(operations.size());
    for (const auto& node : operations) {
      add_phase(node);
    }
  }
  if (phases_.empty()) {
    throw std::runtime_error{"A timestamp workload requires at least one phase."};
  }

  // regard leading phases as warm-up if specified
  if (const auto& warm_up = workload["warm_up_phases"]; warm_up && !warm_up.IsNull()) {
    warm_up_phase_num_ = warm_up.as<size_t>();
    if (warm_up_phase_num_ >= phases_.size()) {
      throw std::runtime_error{"Warm-up phases must be fewer than all the phases."};
    }
  }
  Reset();

  // an index is empty at the beginning without initialization
  const auto& init = workload["initialization"];
  if (!init) return;
  if (const auto& num = init["num"]; num.IsScalar() && num.Scalar() == "all") {
    throw std::runtime_error{"Timestamp workloads do not support `initialization.num: all`."};
  }
  init_num_ = static_cast<size_t>(init["num"].as<double>());
  if (const auto& interval = init["interval"]; interval) {
    interval_ = static_cast<Key>(interval.as<double>());  // accept a format like `1e3`
  }
  if (interval_ == 0) {
    throw std::runtime_error{"The interval of initial timestamps must be positive."};
  }
}

/*############################################################################*
 * Public APIs
 *############################################################################*/

void
TimestampWorkload::Reset()
{
  // a schedule starts when any worker thread checks its phase first
  std::vector<std::chrono::nanoseconds> durations{};
  durations.reserve(phases_.size());
  for (const auto& phase : phases_) {
    durations.emplace_back(phase.duration);
  }
  schedule_ = std::make_unique<PhaseSchedule>(durations);
}

auto
TimestampWorkload::GetOPTypes() const  //
    -> std::vector<OPType>
{
  std::vector<OPType> types{};
  for (const auto& phase : phases_) {
    const auto& phase_types = phase.op_selector.GetOPTypes();
    types.insert(types.end(), phase_types.begin(), phase_types.end());
  }
  std::ranges::sort(types);
  const auto& [last, end] = std::ranges::unique(types);
  types.erase(last, end);
  return types;
}

auto
TimestampWorkload::CreateInitData(                   //
    [[maybe_unused]] const size_t thread_num) const  //
    -> std::vector<std::tuple<Key, Payload, size_t>>
{
  std::vector<std::tuple<Key, Payload, size_t>> entries{};
  if (init_num_ == 0) return entries;

  const auto now = Now();
  if (now / interval_ < init_num_) {
    throw std::runtime_error{"Initial timestamps underflow; reduce their number or interval."};
  }
  entries.reserve(init_num_);
  for (size_t i = init_num_; i > 0; --i) {
    // use raw timestamps as payloads to keep their MSB unset (see `Payload`)
    const auto ts = now - (interval_ * i);
    entries.emplace_back(reverse_ ^ ts, ts, sizeof(Key));
  }
  if (reverse_ != 0) {
    std::ranges::reverse(entries);  // reversed timestamps are in descending order
  }
  return entries;
}

}  // namespace dbgroup::index_bench
