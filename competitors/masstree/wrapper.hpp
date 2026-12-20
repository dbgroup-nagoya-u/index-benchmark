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
 * @brief A holder of Masstrees in a given version.
 *
 * @tparam Masstree A class template of Masstrees (e.g.,
 * `::dbgroup::index::masstree::Masstree`).
 * @tparam AddTargets An alias template for adding the targets of the Masstrees
 * to garbage collectors (e.g., `::dbgroup::index::masstree::AddMasstreeTargets_t`).
 * @note Use `masstree_family::<version>::WithLock<Lock>::Type` as a competitor
 * class template. Other versions of Masstrees are renamed into different
 * namespaces (see `competitors/masstree/competitor.cmake`).
 */
template <template <class, class, class, ::dbgroup::lock::OptimisticallyLockable, class>
          class Masstree,
          template <class, class>
          class AddTargets>
struct MasstreeFamily {
  /**
   * @brief A holder of Masstrees with a given lock class.
   *
   * @tparam Lock A class for locking each node.
   */
  template <::dbgroup::lock::OptimisticallyLockable Lock>
  struct WithLock {
    /**
     * @brief Masstree using the given lock class, which ignores a given
     * comparator.
     *
     * Masstree compares keys by their binary representations, so it does not
     * receive comparators.
     *
     * @tparam Key A class of stored keys.
     * @tparam Payload A class of stored payloads.
     * @tparam Comp A comparator class for keys (ignored).
     */
    template <class Key, class Payload, class Comp = std::less<Key>>
    using Type = Masstree<Key,
                          Payload,
                          AddTargets<::dbgroup::memory::EpochBasedGC<>, Payload>,
                          Lock,
                          Payload>;
  };
};

/// @brief Holders of Masstrees for each version.
namespace masstree_family
{
/// @brief Masstree in the latest version.
using masstree = MasstreeFamily<::dbgroup::index::masstree::Masstree,
                                ::dbgroup::index::masstree::AddMasstreeTargets_t>;
}  // namespace masstree_family

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_MASSTREE_WRAPPER_HPP_
