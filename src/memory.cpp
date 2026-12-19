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
#include "dbgroup/index_benchmark/memory.hpp"

// external libraries
#if defined(INDEX_BENCH_USE_MIMALLOC)
#include <mimalloc.h>
#endif
#if defined(__linux__)
#include <linux/prctl.h>
#include <sys/prctl.h>
#endif

namespace dbgroup::index_bench
{
void
ReleaseFreeMemory()
{
#if defined(INDEX_BENCH_USE_MIMALLOC)
  mi_collect(true);  // also purge pages of terminated threads (e.g., bulkloading)
#endif
}

void
DisableHugePages()
{
#if defined(__linux__)
  ::prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0);  // NOLINT(*-vararg): a system call
#endif
}

}  // namespace dbgroup::index_bench
