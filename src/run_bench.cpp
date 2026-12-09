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

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <exception>
#include <iomanip>
#include <iostream>
#include <locale>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

// external system libraries
#include <gflags/gflags.h>

// external libraries
#include "dbgroup/benchmark/benchmarker.hpp"
#include "dbgroup/benchmark/validator.hpp"
#include "dbgroup/thread/id_manager.hpp"
#include "yaml-cpp/yaml.h"

// local sources
#include "common.hpp"
#include "competitors.hpp"
#include "index.hpp"
#include "workload/construct_destruct_workload.hpp"
#include "workload/key_space.hpp"
#include "workload/operation_engine.hpp"
#include "workload/timestamp_workload.hpp"
#include "workload/zipf_workload.hpp"

/*############################################################################*
 * Command line arguments
 *############################################################################*/

DEFINE_uint64(  //
    num_thread,
    1,
    "The number of worker threads");
DEFINE_validator(num_thread, &::dbgroup::benchmark::ValidatePositiveValue);

DEFINE_uint64(  //
    timeout,
    600,
    "Seconds to timeout");
DEFINE_validator(timeout, &::dbgroup::benchmark::ValidatePositiveValue);

DEFINE_string(  //
    seed,
    "",
    "A random seed to control reproducibility");
DEFINE_validator(seed, &::dbgroup::benchmark::ValidateStr2UInt);

DEFINE_uint64(  //
    page_size,
    ::dbgroup::index_bench::kDefaultPageSize,
    "A page size for competitors that receive one");
DEFINE_validator(page_size, &::dbgroup::benchmark::ValidatePositiveValue);

DEFINE_bool(  //
    csv,
    false,
    "Output benchmark results as CSV format");

DEFINE_bool(  //
    mem_usage,
    false,
    "true: output memory usage instead of throughput/latency");

namespace dbgroup
{

namespace index
{
/**
 * @retval true because string keys have variable lengths.
 */
template <>
constexpr auto
IsVarLenData<dbgroup::index_bench::StrKey>() noexcept  //
    -> bool
{
  return true;
}

}  // namespace index

namespace index_bench
{
/*############################################################################*
 * Global variables
 *############################################################################*/
// NOLINTBEGIN

/// @brief A flag for indicating any benchmark has been run.
bool _run_any{};

/// @brief A random seed for benchmarks, set after parsing CLI flags.
size_t _seed{};

// NOLINTEND
/*############################################################################*
 * Utility functions
 *############################################################################*/

/**
 * @brief Reserve enough thread IDs for oversubscribing threads.
 *
 * Indexes (e.g., their garbage collectors) assign a unique ID to each thread
 * by `IDManager`, whose default capacity is twice the number of cores. This
 * function extends the capacity to the number of worker threads (or cores for
 * initialization) with spare IDs for the main and background threads.
 *
 * @param worker_num The number of worker threads.
 * @throw std::out_of_range if the required capacity exceeds the limit.
 * @note This function must be called before constructing indexes because they
 * allocate thread-local fields according to the capacity at construction.
 */
void
ReserveThreadIDs(  //
    const size_t worker_num)
{
  constexpr size_t kSpareIDNum = 8;  // the main thread and seven spares
  const auto thread_num = std::max(worker_num, kMaxCoreNum) + kSpareIDNum;
  if (thread_num > ::dbgroup::thread::IDManager::GetMaxThreadNum()) {
    ::dbgroup::thread::IDManager::SetMaxThreadNum(thread_num);
  }
}

/**
 * @brief Run benchmarks of enabled competitors with an operation engine.
 *
 * @tparam OPEngine A class for generating index operations.
 * @param op_engine An operation engine for benchmarks.
 */
template <class OPEngine>
void
AddOperationEngine(  //
    OPEngine& op_engine)
{
  SetCompetitor([&]<template <class, class, class...> class Competitor, bool kHasPageSize>(  //
                    const std::string& target_name) {
    using Index_t = Index<Competitor, OPEngine, kHasPageSize>;
    using Builder = typename benchmark::Benchmarker<Index_t, OPEngine>::Builder;

    // skip competitors that cannot execute the workload to avoid termination
    for (const auto type : op_engine.GetOPTypes()) {
      if (Index_t::IsSupported(type)) continue;
      std::cerr << "WARNING: skip " << target_name << " because it does not support "
                << kOPNames[type].key << " operations.\n";
      return;
    }
    _run_any = true;

    Index_t index{FLAGS_page_size};
    index.Construct(op_engine);

    Builder builder{index, target_name, op_engine};
    builder.SetThreadNum(FLAGS_num_thread);
    builder.SetTargetLatency(                                          //
        {0.0001, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99, 0.999, 0.9999});  // NOLINT
    builder.SetTimeOut(FLAGS_timeout);
    builder.SetRandomSeed(_seed);
    if (FLAGS_csv) {
      builder.OutputAsCSV();
    }
    auto&& bench = builder.Build();

    bench->Run();

    if (!FLAGS_mem_usage) return;
    if (!Index_t::CanReportMemoryUsage()) {
      std::cerr << "WARNING: " << target_name << " does not report memory usage.\n";
      return;
    }

    constexpr size_t kDigits = 17;
    const auto& [used, allocated] = index.MemoryUsage();
    if (FLAGS_csv) {
      std::cout << "Memory,Used,Total," << used << "\n"
                << "Memory,Allocated,Total," << allocated << "\n";
    } else {
      std::ostringstream oss;
      oss.imbue(std::locale(""));
      oss << std::right << "Memory Usage [byte]:\n"
          << "  Used size: " << std::setw(kDigits) << used << "\n"
          << "  Allocated: " << std::setw(kDigits) << allocated << "\n\n";
      std::cout << oss.str();
    }
  });
}

/**
 * @brief Create a key space according to a dataset configuration.
 *
 * @tparam Key A class of keys.
 * @param dataset A dataset configuration.
 * @return The created key space.
 */
template <class Key>
auto
CreateKeySpace(                 //
    const YAML::Node& dataset)  //
    -> std::unique_ptr<KeySpace<Key>>
{
  const auto key_num = static_cast<size_t>(dataset["num"].as<double>());
  std::optional<size_t> seed{};
  if (!dataset["has_locality"].as<bool>()) {
    seed = _seed;
  }

  if constexpr (std::is_same_v<Key, StrKey>) {
    const auto& src = dataset["src"];
    if (src["type"].as<std::string>() != "simulation") {
      const auto& path = src["path"].as<std::string>();
      return std::make_unique<KeySpace<Key>>(key_num, seed, path);
    }
  }
  return std::make_unique<KeySpace<Key>>(key_num, seed);
}

/**
 * @brief Run benchmarks of a workload that uses a dataset.
 *
 * @tparam Key A class of keys.
 * @param workload A workload configuration loaded from a YAML file.
 * @param workload_type The type of the workload.
 */
template <class Key>
void
RunWithDataset(  //
    const YAML::Node& workload,
    const std::string& workload_type)
{
  const auto worker_num = FLAGS_num_thread;
  auto keys = CreateKeySpace<Key>(workload["dataset"]);
  if (workload_type == "zipf") {
    using Workload = ZipfWorkload<Key>;
    OperationEngine<Workload> op_eng{Workload{workload, worker_num, _seed, std::move(keys)}};
    AddOperationEngine(op_eng);
  } else {
    using Workload = ConstructDestructWorkload<Key>;
    const auto is_construct = workload_type == "construct";
    OperationEngine<Workload> op_eng{Workload{workload, is_construct, worker_num, std::move(keys)}};
    AddOperationEngine(op_eng);
  }
}

/**
 * @brief Run benchmarks according to a workload configuration.
 *
 * @param workload A workload configuration loaded from a YAML file.
 */
void
Run(  //
    const YAML::Node& workload)
{
  const auto& workload_type = workload["workload"].as<std::string>();
  if (workload_type == "timestamp") {
    OperationEngine<TimestampWorkload> op_eng{TimestampWorkload{workload, FLAGS_num_thread}};
    AddOperationEngine(op_eng);
    return;
  }
  if (workload_type != "zipf" && workload_type != "construct" && workload_type != "destruct") {
    throw std::runtime_error{"Unknown workload type: " + workload_type};
  }

  const auto& key_type = workload["dataset"]["type"].as<std::string>();
  if (key_type == "integer") {
    RunWithDataset<UIntKey>(workload, workload_type);
  } else if (key_type == "string") {
    RunWithDataset<StrKey>(workload, workload_type);
  } else {
    throw std::runtime_error{"Unknown dataset type: " + key_type};
  }
}

}  // namespace index_bench
}  // namespace dbgroup

/*############################################################################*
 * Main function
 *############################################################################*/

auto
main(  //
    int argc,
    char** argv)  //
    -> int
{
  // parse command line options
  constexpr auto kRemoveFlags = true;
  const auto usage = std::string{"Usage: "} + argv[0] + " [options] <workload_yaml>";  // NOLINT
  gflags::SetUsageMessage("Measure throughput/latency of thread-safe indexes.\n" + usage);
  gflags::ParseCommandLineFlags(&argc, &argv, kRemoveFlags);
  if (argc != 2) {
    std::cerr << "ERROR: specify exactly one workload YAML file.\n" << usage << "\n";
    return 1;
  }

  dbgroup::index_bench::_seed = FLAGS_seed.empty() ? std::random_device{}()  //
                                                   : std::stoul(FLAGS_seed);
  dbgroup::index_bench::_run_any = false;
  try {
    dbgroup::index_bench::ReserveThreadIDs(FLAGS_num_thread);
    dbgroup::index_bench::Run(YAML::LoadFile(argv[1]));  // NOLINT
  } catch (const std::exception& e) {
    std::cerr << "ERROR: " << e.what() << "\n";
    return 1;
  }
  if (!dbgroup::index_bench::_run_any) {
    std::cerr << "WARNING: no benchmark targets were run.\n";
  }

  return 0;
}
