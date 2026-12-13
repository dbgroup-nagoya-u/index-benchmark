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

// the corresponding header
#include "dbgroup/index_benchmark/workload/construct_destruct_workload.hpp"

// C++ standard libraries
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/init_entries.hpp"

namespace dbgroup::index_bench
{
/*############################################################################*
 * Constructors
 *############################################################################*/

template <class Key>
ConstructDestructWorkload<Key>::ConstructDestructWorkload(  //
    const YAML::Node& workload,
    const bool is_construct,
    const size_t worker_num,
    const size_t seed,
    std::unique_ptr<KeySpace> keys)
    : rec_num_{keys->Size()}
    , partitioned_{workload["partitioned"].as<bool>()}
    , reversed_{workload["reversed"].as<bool>()}
    , diff_{(partitioned_ ? 1 : static_cast<int>(worker_num)) * (reversed_ ? -1 : 1)}
    , op_type_{is_construct ? kInsertRelevant : kDelete}
    , keys_{std::move(keys)}
{
  // reject warm-up phases because this workload has no phases
  if (const auto& warm_up = workload["warm_up_phases"]; warm_up && !warm_up.IsNull()) {
    throw std::runtime_error{"Construct/destruct workloads do not support warm-up phases."};
  }

  // insert the remaining records or delete the initial ones
  if (const auto& init = workload["initialization"]; init) {
    init_num_ = static_cast<size_t>(init["num"].as<double>());
  }
  if (init_num_ > rec_num_) {
    throw std::runtime_error{"`initialization.num` must not exceed `dataset.num`."};
  }
  const auto op_num = is_construct ? rec_num_ - init_num_ : init_num_;
  if (op_num == 0) {
    throw std::runtime_error{is_construct
                                 ? "Construct workloads require records other than initial ones."
                                 : "Destruct workloads require `initialization.num`."};
  }
  id_offset_ = is_construct ? init_num_ : 0;

  // process keys in a random order if they have no locality
  if (!workload["dataset"]["has_locality"].as<bool>()) {
    perm_.emplace(0, rec_num_ - 1, seed);
  }

  // assign remainders to threads with smaller IDs to align strided positions
  exec_nums_.reserve(worker_num);
  for (size_t thread_id = 0; thread_id < worker_num; ++thread_id) {
    exec_nums_.emplace_back((op_num + worker_num - 1 - thread_id) / worker_num);
  }
}

/*############################################################################*
 * Public APIs
 *############################################################################*/

template <class Key>
auto
ConstructDestructWorkload<Key>::CreateInitData(  //
    const size_t thread_num) const               //
    -> std::vector<std::tuple<Key, Payload, size_t>>
{
  return CreateInitEntries(*keys_, init_num_, perm_, thread_num);
}

/*############################################################################*
 * Internal APIs
 *############################################################################*/

template <class Key>
auto
ConstructDestructWorkload<Key>::GetBeginPosition(  //
    const size_t thread_id) const noexcept         //
    -> size_t
{
  size_t pos{};
  if (partitioned_) {
    for (size_t i = 0; i < thread_id; ++i) {
      pos += exec_nums_[i];
    }
    if (reversed_) {
      pos += exec_nums_[thread_id] - 1;
    }
  } else {
    pos = thread_id;
    if (reversed_ && exec_nums_[thread_id] > 0) {
      // start from the last position of this thread's stride
      pos += exec_nums_.size() * (exec_nums_[thread_id] - 1);
    }
  }
  return pos;
}

/*############################################################################*
 * Explicit instantiation definitions
 *############################################################################*/

template class ConstructDestructWorkload<UIntKey>;
template class ConstructDestructWorkload<StrKey>;

}  // namespace dbgroup::index_bench
