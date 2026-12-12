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
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/operation_selector.hpp"

namespace dbgroup::index_bench
{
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
    , worker_num_{worker_num}
{
  const auto& dataset = workload["dataset"];
  const auto has_locality = dataset["has_locality"].as<bool>();
  const auto& vary_hot_spot = workload["vary_hot_spot"];
  const auto vary_hot = vary_hot_spot && vary_hot_spot.as<bool>();

  // accept a single phase as a map
  const auto& operations = workload["operations"];
  std::vector<YAML::Node> nodes{};
  if (operations.IsMap()) {
    nodes.emplace_back(operations);
  } else {
    nodes.reserve(operations.size());
    for (const auto& node : operations) {
      nodes.emplace_back(node);
    }
  }
  if (nodes.empty()) {
    throw std::runtime_error{"A zipf workload requires at least one phase."};
  }

  // prepare operation types first to check whether records are inserted
  std::vector<OPSelector> op_selectors{};
  op_selectors.reserve(nodes.size());
  auto has_inserts = false;
  for (const auto& node : nodes) {
    const auto& selector = op_selectors.emplace_back(  //
        node["ratios"], worker_num, node["per_thread"].as<bool>());
    has_inserts |= std::ranges::any_of(selector.GetOPTypes(), IsInsert);
  }

  // the key space holds keys of inserted records in addition to initial ones
  init_num_ = std::min(static_cast<size_t>(dataset["num"].as<double>()), keys_->Size());
  if (init_num_ == 0) {
    throw std::runtime_error{"A zipf workload requires at least one initial record."};
  }
  max_num_ = has_inserts ? keys_->Size() : init_num_;
  if (has_inserts && max_num_ <= init_num_) {
    throw std::runtime_error{"Insert operations require `dataset.max_num` more than `num`."};
  }

  RandEngine rand{seed};
  const auto create_selector = [&](const YAML::Node& node) -> KeySelector {
    const auto skew = node["skew_parameter"].as<double>();
    const auto& dist = node["key_distribution"];
    if (!dist || dist.IsNull()) {
      throw std::runtime_error{"Each phase of a zipf workload requires `key_distribution`."};
    }
    const auto& dist_name = dist.as<std::string>();
    if (dist_name == "zipfian") {
      if (has_inserts && vary_hot) {
        // hot spots may be on records that have not been inserted
        throw std::runtime_error{"Zipfian distributions with inserts cannot vary hot spots."};
      }
      // make the oldest records popular unless varying hot spots
      const auto hot_seed = vary_hot ? std::optional<uint64_t>{rand()} : std::nullopt;
      return ZipfianKeySelector{max_num_, skew, hot_seed};
    }
    if (dist_name == "scrambled_zipfian") {
      // scatter popular records, which are fixed among phases unless varying hot spots
      return ScrambledZipfianKeySelector{max_num_, skew, vary_hot ? rand() : seed};
    }
    if (dist_name == "latest") {
      // make recently inserted records popular
      return LatestKeySelector{max_num_, skew};
    }
    throw std::runtime_error{"Unknown key distribution: " + dist_name};
  };
  phases_.reserve(nodes.size());
  for (size_t i = 0; i < nodes.size(); ++i) {
    const auto& node = nodes[i];
    phases_.emplace_back(  //
        std::chrono::seconds{node["duration"].as<size_t>()}, std::move(op_selectors[i]),
        ScanSizeSelector{node["scan_size"]}, create_selector(node));
  }

  // scatter records over a key space as YCSB does by hashing record IDs
  if (!has_locality) {
    key_perm_.emplace(0, max_num_ - 1, rand());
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

  // restart issuing IDs because an index is rebuilt for each run
  if (max_num_ > init_num_) {
    counter_ = std::make_unique<AcknowledgedCounter>(init_num_, max_num_, worker_num_);
  }
}

template <class Key>
auto
ZipfWorkload<Key>::CreateInitData() const  //
    -> std::tuple<size_t, bool, std::vector<std::tuple<Key, Payload, size_t>>>
{
  std::vector<std::tuple<Key, Payload, size_t>> entries{};
  entries.reserve(init_num_);
  const auto add_entry = [&](const size_t pos) {
    const auto& [key, key_len] = keys_->GetKey(pos);
    entries.emplace_back(key, pos, key_len);
  };
  if (!key_perm_ || init_num_ == max_num_) {
    // a permutation without insertions maps IDs to all the positions
    for (size_t pos = 0; pos < init_num_; ++pos) {
      add_entry(pos);
    }
  } else {
    // mark scattered positions to list them in ascending order for bulkloading
    constexpr size_t kWordBits = std::numeric_limits<uint64_t>::digits;
    std::vector<uint64_t> bitmap((max_num_ + kWordBits - 1) / kWordBits);
    for (size_t id = 0; id < init_num_; ++id) {
      const auto pos = (*key_perm_)(id);
      bitmap[pos / kWordBits] |= uint64_t{1} << (pos % kWordBits);
    }
    for (size_t i = 0; i < bitmap.size(); ++i) {
      for (auto word = bitmap[i]; word != 0; word &= word - 1) {
        add_entry(i * kWordBits + static_cast<size_t>(std::countr_zero(word)));
      }
    }
  }
  return {init_.GetWorkerNum(), init_.use_bulkload, std::move(entries)};
}

/*############################################################################*
 * Explicit instantiation definitions
 *############################################################################*/

template class ZipfWorkload<UIntKey>;
template class ZipfWorkload<StrKey>;

}  // namespace dbgroup::index_bench
