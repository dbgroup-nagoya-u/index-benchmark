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
#include <cstdint>
#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

// external libraries
#include <absl/flags/flag.h>
#include <absl/flags/parse.h>
#include <absl/flags/usage.h>
#include <yaml-cpp/yaml.h>

// our libraries
#include <dbgroup/benchmark/absl_flags.hpp>
#include <dbgroup/benchmark/benchmarker.hpp>
#include <dbgroup/benchmark/utility.hpp>
#include <dbgroup/benchmark/validator.hpp>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/competitors.hpp"
#include "dbgroup/index_benchmark/index.hpp"
#include "dbgroup/index_benchmark/workload/construct_destruct_workload.hpp"
#include "dbgroup/index_benchmark/workload/key_distribution.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"
#include "dbgroup/index_benchmark/workload/operation_engine.hpp"
#include "dbgroup/index_benchmark/workload/timestamp_workload.hpp"
#include "dbgroup/index_benchmark/workload/zipf_workload.hpp"

/*############################################################################*
 * Command line arguments
 *############################################################################*/

// NOLINTBEGIN(cppcoreguidelines-avoid-non-const-global-variables)

// --num_thread, --timeout, --seed, --affinity, --timeline_interval,
// --target_latency, and --csv are defined by cpp-benchmark

ABSL_FLAG(  //
    size_t,
    page_size,
    ::dbgroup::index_bench::kDefaultPageSize,
    "A page size for competitors that receive one.");

ABSL_FLAG(  //
    ::dbgroup::benchmark::flags::ThreadNum,
    num_init_thread,
    {},
    "The number of threads for initialization (default: half of logical cores).");

ABSL_FLAG(  //
    bool,
    use_bulkload,
    false,
    "Use bulkloading for initialization if possible.");

ABSL_FLAG(  //
    bool,
    mem_usage,
    false,
    "Output memory usage after throughput/latency.");

INDEX_BENCH_DEFINE_COMPETITOR_FLAGS

// NOLINTEND(cppcoreguidelines-avoid-non-const-global-variables)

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
// NOLINTBEGIN(cppcoreguidelines-avoid-non-const-global-variables)

/// @brief A flag for indicating any benchmark has been run.
bool glob_run_any{};

/// @brief A random seed for benchmarks, set after parsing CLI flags.
size_t glob_seed{};

/// @brief The number of worker threads, set after parsing CLI flags.
size_t glob_thread_num{};

/// @brief The number of threads for initialization, set after parsing CLI flags.
size_t glob_init_thread_num{};

// NOLINTEND(cppcoreguidelines-avoid-non-const-global-variables)
/*############################################################################*
 * Utility functions
 *############################################################################*/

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
    glob_run_any = true;

    Index_t index{absl::GetFlag(FLAGS_page_size)};
    index.Construct(op_engine, glob_init_thread_num, absl::GetFlag(FLAGS_use_bulkload),
                    benchmark::flags::GetAffinityPolicy());

    Builder builder{index, target_name, op_engine};
    benchmark::flags::ApplyFlags(builder);
    builder.SetWarmUpPhaseNum(op_engine.GetWarmUpPhaseNum());
    if (absl::GetFlag(FLAGS_mem_usage)) {
      if (Index_t::CanReportMemoryUsage()) {
        builder.AddMetric("Memory", "byte", [&index] {
          const auto& [used, allocated] = index.MemoryUsage();
          return std::vector<benchmark::Measurement>{
              {"Used", "Total", static_cast<uint64_t>(used)},
              {"Allocated", "Total", static_cast<uint64_t>(allocated)},
          };
        });
      } else {
        std::cerr << "WARNING: " << target_name << " does not report memory usage.\n";
      }
    }
    auto&& bench = builder.Build();

    op_engine.Reset();  // restart phases because the engine is shared among competitors
    bench->Run();
  });
}

/**
 * @brief Create a key space according to a dataset configuration.
 *
 * @tparam Key A class of keys.
 * @param dataset A dataset configuration.
 * @param key_num The number of keys.
 * @return The created key space.
 * @throw std::runtime_error if the distribution of keys or its parameters are
 * unknown.
 */
template <class Key>
auto
CreateKeySpace(  //
    const YAML::Node& dataset,
    const size_t key_num)  //
    -> std::unique_ptr<KeySpace<Key>>
{
  const auto& src = dataset["src"];
  if constexpr (std::is_same_v<Key, StrKey>) {
    if (src["type"].as<std::string>() != "simulation") {
      const auto& path = src["path"].as<std::string>();
      return std::make_unique<KeySpace<Key>>(key_num, path);
    }
  }

  const auto& [distribution, params] = ParseKeyDistributionConfig(src);
  return std::make_unique<KeySpace<Key>>(  //
      key_num, distribution, params, glob_seed, glob_init_thread_num);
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
  const auto worker_num = glob_thread_num;
  const auto& dataset = workload["dataset"];
  const auto key_num = static_cast<size_t>(dataset["num"].as<double>());
  if (workload_type == "zipf") {
    auto keys = CreateKeySpace<Key>(dataset, key_num);
    using Workload = ZipfWorkload<Key>;
    OperationEngine<Workload> op_eng{Workload{workload, worker_num, glob_seed, std::move(keys)}};
    AddOperationEngine(op_eng);
  } else {
    auto keys = CreateKeySpace<Key>(dataset, key_num);
    using Workload = ConstructDestructWorkload<Key>;
    const auto is_construct = workload_type == "construct";
    OperationEngine<Workload> op_eng{
        Workload{workload, is_construct, worker_num, glob_seed, std::move(keys)}};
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
    OperationEngine<TimestampWorkload> op_eng{TimestampWorkload{workload, glob_thread_num}};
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
  const auto usage = std::string{"Usage: "} + argv[0] + " [options] <workload_yaml>";
  absl::SetProgramUsageMessage("Measure throughput/latency of thread-safe indexes.\n" + usage);
  dbgroup::benchmark::flags::AddFlagsToHelp();
  const auto& args = absl::ParseCommandLine(argc, argv);
  if (args.size() != 2) {
    std::cerr << "ERROR: specify exactly one workload YAML file.\n" << usage << "\n";
    return 1;
  }
  if (absl::GetFlag(FLAGS_page_size) == 0) {
    std::cerr << "ERROR: A page size must be positive.\n";
    return 1;
  }

  dbgroup::index_bench::glob_run_any = false;
  try {
    // reserve thread IDs before constructing indexes
    dbgroup::index_bench::glob_seed = dbgroup::benchmark::flags::GetRandomSeed();
    dbgroup::index_bench::glob_thread_num = dbgroup::benchmark::flags::GetThreadNum();
    dbgroup::index_bench::glob_init_thread_num = absl::GetFlag(FLAGS_num_init_thread).value;
    if (!dbgroup::benchmark::ReserveThreadIDs(dbgroup::index_bench::glob_init_thread_num)) {
      throw std::out_of_range{"Thread IDs cannot be reserved for initialization."};
    }
    dbgroup::index_bench::Run(YAML::LoadFile(args[1]));
  } catch (const std::exception& e) {
    std::cerr << "ERROR: " << e.what() << "\n";
    return 1;
  }
  if (!dbgroup::index_bench::glob_run_any) {
    std::cerr << "WARNING: no benchmark targets were run.\n";
  }

  return 0;
}
