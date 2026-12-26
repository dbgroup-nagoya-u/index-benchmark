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

#ifndef DBGROUP_INDEX_BENCHMARK_RUN_COMPETITOR_HPP_
#define DBGROUP_INDEX_BENCHMARK_RUN_COMPETITOR_HPP_

// C++ standard libraries
#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

// our libraries
#include <dbgroup/benchmark/absl_flags.hpp>
#include <dbgroup/benchmark/benchmarker.hpp>
#include <dbgroup/benchmark/utility.hpp>
#include <dbgroup/index/utility.hpp>  // IWYU pragma: keep (for specialization)

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/index.hpp"
#include "dbgroup/index_benchmark/memory.hpp"
#include "dbgroup/index_benchmark/runner.hpp"

namespace dbgroup
{
namespace index
{
/**
 * @retval true because string keys have variable lengths.
 * @note Every source file that instantiates indexes must see this
 * specialization, so include this header before the headers of competitors.
 */
template <>
constexpr auto
IsVarLenData<::dbgroup::index_bench::StrKey>() noexcept  //
    -> bool
{
  return true;
}

}  // namespace index

namespace index_bench
{
/**
 * @brief Run a benchmark of a competitor with an operation engine.
 *
 * @tparam Competitor A class template of a competitor.
 * @tparam kHasPageSize A flag for passing a page size to the competitor.
 * @tparam OPEngine A class for generating index operations.
 * @param op_engine An operation engine for benchmarks.
 * @param target_name The label of the competitor.
 * @param config Settings of benchmarks.
 * @retval true if the benchmark has been run.
 * @retval false if the competitor cannot execute the workload.
 */
template <template <class, class, class...> class Competitor, bool kHasPageSize, class OPEngine>
auto
RunCompetitor(  //
    OPEngine& op_engine,
    const std::string& target_name,
    const RunConfig& config)  //
    -> bool
{
  using Index_t = Index<Competitor, OPEngine, kHasPageSize>;
  using Builder = typename benchmark::Benchmarker<Index_t, OPEngine>::Builder;

  // skip competitors that cannot execute the workload to avoid termination
  for (const auto type : op_engine.GetOPTypes()) {
    if (Index_t::IsSupported(type)) continue;
    std::cerr << "WARNING: skip " << target_name << " because it does not support "
              << kOPNames[type].key << " operations.\n";
    return false;
  }

  // read memory usage before construction to exclude datasets from memory timelines, and
  // release memory freed in construction (e.g., buffers for bulkloading) before measurement
  if (benchmark::flags::OutputsMemoryTimeline()) {
    ReleaseFreeMemory();
  }
  const auto memory_baseline = benchmark::flags::ReadMemoryBaseline();
  Index_t index{config.page_size, config.max_retry};
  index.Construct(op_engine, config.init_thread_num, config.use_bulkload, config.seed,
                  benchmark::flags::GetAffinityPolicy());
  if (memory_baseline) {
    ReleaseFreeMemory();
  }

  Builder builder{index, target_name, op_engine};
  benchmark::flags::ApplyFlags(builder, memory_baseline);
  builder.SetWarmUpPhaseNum(op_engine.GetWarmUpPhaseNum());
  if (config.mem_usage) {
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
  return true;
}

}  // namespace index_bench
}  // namespace dbgroup

#endif  // DBGROUP_INDEX_BENCHMARK_RUN_COMPETITOR_HPP_
