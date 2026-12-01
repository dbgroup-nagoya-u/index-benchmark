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

#ifndef INDEX_BENCHMARK_COMPETITORS_B_TREE_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_B_TREE_WRAPPER_HPP_

// C++ standard libraries
#include <functional>

// external C++ libraries
#include <dbgroup/index/b_tree/b_tree.hpp>
#include <dbgroup/lock/omcs_lock.hpp>
#include <dbgroup/lock/optimistic_lock.hpp>
#include <dbgroup/lock/optiql.hpp>
#include <dbgroup/lock/utility.hpp>
#include <dbgroup/memory/epoch_based_gc.hpp>

namespace dbgroup::index_bench
{
/**
 * @brief A holder of B-trees in a given version.
 *
 * @tparam BTree A class template of B-trees (e.g., `::dbgroup::index::b_tree::BTree`).
 * @note Use `BTreeFamily<BTree>::WithLock<Lock>::Type` as a competitor class
 * template. Other versions of B-trees are renamed into different namespaces
 * (see `competitors/b_tree/competitor.cmake`).
 */
template <template <class, class, class, class, ::dbgroup::lock::OptimisticallyLockable, class>
          class BTree>
struct BTreeFamily {
  /**
   * @brief A holder of B-trees with a given lock class.
   *
   * @tparam Lock A class for locking each node.
   */
  template <::dbgroup::lock::OptimisticallyLockable Lock>
  struct WithLock {
    /**
     * @brief A B-tree using the given lock class.
     *
     * @tparam Key A class of stored keys.
     * @tparam Payload A class of stored payloads.
     * @tparam Comp A comparator class for keys.
     */
    template <class Key, class Payload, class Comp = std::less<Key>>
    using Type = BTree<Key, Payload, Comp, ::dbgroup::memory::EpochBasedGC<>, Lock, Payload>;
  };
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_B_TREE_WRAPPER_HPP_
