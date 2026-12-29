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

#ifndef INDEX_BENCHMARK_COMPETITORS_MASSTREE_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_MASSTREE_WRAPPER_HPP_

// C++ standard libraries
#include <functional>

// our libraries
#include <dbgroup/index/masstree/masstree.hpp>
#include <dbgroup/lock/omcs_lock.hpp>        // IWYU pragma: keep (for competitor names)
#include <dbgroup/lock/optimistic_lock.hpp>  // IWYU pragma: keep (for competitor names)
#include <dbgroup/lock/utility.hpp>
#include <dbgroup/memory/epoch_based_gc.hpp>

namespace dbgroup::index_bench
{
/**
 * @brief A holder of Masstrees with a given lock class.
 *
 * @tparam Lock A class for locking each node.
 * @note Use `MasstreeWithLock<Lock>::Type` as a competitor class template.
 */
template <::dbgroup::lock::OptimisticallyLockable Lock>
struct MasstreeWithLock {
  /**
   * @brief Masstree using the given lock class, which ignores a given comparator.
   *
   * Masstree compares keys by their binary representations, so it does not
   * receive comparators.
   *
   * @tparam Key A class of stored keys.
   * @tparam Payload A class of stored payloads.
   * @tparam Comp A comparator class for keys (ignored).
   */
  template <class Key, class Payload, class Comp = std::less<Key>>
  using Type = ::dbgroup::index::masstree::Masstree<
      Key,
      Payload,
      ::dbgroup::index::masstree::AddMasstreeTargets_t<::dbgroup::memory::EpochBasedGC<>, Payload>,
      Lock,
      Payload>;
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_MASSTREE_WRAPPER_HPP_
