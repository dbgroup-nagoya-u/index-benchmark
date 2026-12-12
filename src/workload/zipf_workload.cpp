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
#include "dbgroup/index_benchmark/workload/zipf_workload.hpp"

// C++ standard libraries
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/random/key_selector.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"

namespace dbgroup::index_bench
{
namespace
{
/*############################################################################*
 * Local type aliases
 *############################################################################*/

using ::dbgroup::random::ScrambledZipfianKeySelector;
using ::dbgroup::random::ZipfianKeySelector;

}  // namespace

/*############################################################################*
 * Constructors
 *############################################################################*/

template <class Key>
ZipfWorkload<Key>::ZipfWorkload(  //
    const YAML::Node& workload,
    const size_t worker_num,
    const size_t seed,
    std::unique_ptr<KeySpace> keys)
    : keys_{std::move(keys)}
{
  const auto& operations = workload["operations"];
  const auto& vary_hot_spot = workload["vary_hot_spot"];
  const auto vary_hot = vary_hot_spot && vary_hot_spot.as<bool>();
  const auto has_locality = workload["dataset"]["has_locality"].as<bool>();
  RandEngine rand{seed};
  const auto create_selector = [&](const double skew) -> KeySelector {
    const auto key_num = keys_->Size();
    if (!has_locality) {
      // scatter popular keys, which are fixed among phases unless varying hot spots
      return ScrambledZipfianKeySelector{key_num, skew, vary_hot ? rand() : seed};
    }
    // place popular keys at the head of a key space unless varying hot spots
    const auto hot_seed = vary_hot ? std::optional<uint64_t>{rand()} : std::nullopt;
    return ZipfianKeySelector{key_num, skew, hot_seed};
  };
  const auto add_phase = [&](const YAML::Node& node) {
    phases_.emplace_back(  //
        std::chrono::seconds{node["duration"].as<size_t>()},
        OPSelector{node["ratios"], worker_num, node["per_thread"].as<bool>()},
        node["scan_size"].IsNull() ? 0 : node["scan_size"].as<size_t>(),
        create_selector(node["skew_parameter"].as<double>()));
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
    throw std::runtime_error{"A zipf workload requires at least one phase."};
  }

  // regard leading phases as warm-up if specified
  if (const auto& warm_up = workload["warm_up_phases"]; warm_up && !warm_up.IsNull()) {
    warm_up_phase_num_ = warm_up.as<size_t>();
    if (warm_up_phase_num_ >= phases_.size()) {
      throw std::runtime_error{"Warm-up phases must be fewer than all the phases."};
    }
  }

  init_ = InitParameter::Load(workload);
  Reset();
}

/*############################################################################*
 * Public APIs
 *############################################################################*/

template <class Key>
auto
ZipfWorkload<Key>::GetOPTypes() const  //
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

template <class Key>
void
ZipfWorkload<Key>::Reset()
{
  // a schedule starts when any worker thread checks its phase first
  std::vector<std::chrono::nanoseconds> durations{};
  durations.reserve(phases_.size());
  for (const auto& phase : phases_) {
    durations.emplace_back(phase.duration);
  }
  schedule_ = std::make_unique<PhaseSchedule>(durations);
}

template <class Key>
auto
ZipfWorkload<Key>::CreateInitData() const  //
    -> std::tuple<size_t, bool, std::vector<std::tuple<Key, Payload, size_t>>>
{
  return {init_.GetWorkerNum(), init_.use_bulkload, keys_->CreateEntries()};
}

/*############################################################################*
 * Explicit instantiation definitions
 *############################################################################*/

template class ZipfWorkload<UIntKey>;
template class ZipfWorkload<StrKey>;

}  // namespace dbgroup::index_bench
