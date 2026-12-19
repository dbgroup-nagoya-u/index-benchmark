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

#ifndef DBGROUP_INDEX_BENCHMARK_MEMORY_HPP_
#define DBGROUP_INDEX_BENCHMARK_MEMORY_HPP_

namespace dbgroup::index_bench
{
/**
 * @brief Return memory freed but kept by mimalloc to the OS (no-op without
 * mimalloc).
 *
 * mimalloc keeps freed memory for reuse, which `malloc_trim` in cpp-benchmark
 * does not release. Such memory inflates the RSS after constructing indexes,
 * and then hides memory allocated during measurement (e.g., stopwatches of
 * workers) from memory timelines. Call this function before reading a baseline
 * of memory timelines and after constructing an index.
 */
void ReleaseFreeMemory();

/**
 * @brief Disable transparent huge pages (THP) of this process for memory
 * timelines (no-op other than Linux).
 *
 * mimalloc requests THP for its arenas, so the RSS grows in units of huge pages
 * (e.g., 2 MiB), which hide memory allocated during measurement (e.g.,
 * stopwatches of workers subtracted from memory timelines). Note that this may
 * change performance because of TLB misses.
 *
 * @note Call this function as early as possible (i.e., right after parsing
 * command line options), because it does not split existing huge pages.
 */
void DisableHugePages();

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_MEMORY_HPP_
