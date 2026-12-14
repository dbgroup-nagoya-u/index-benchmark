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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_SOSD_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_SOSD_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string_view>
#include <vector>

namespace dbgroup::index_bench
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The size of the header of SOSD datasets (i.e., the number of keys).
constexpr size_t kSOSDHeaderSize = sizeof(uint64_t);

/// @brief The size of integer keys used if a dataset does not specify it.
constexpr size_t kDefaultSOSDKeySize = sizeof(uint64_t);

/*############################################################################*
 * Utility functions
 *############################################################################*/

/**
 * @param path The path of a dataset.
 * @retval true if the path has an extension of Blosc2 frames (`.b2frame` or
 * `.b2f`).
 * @retval false otherwise.
 */
[[nodiscard]]
auto IsBlosc2Frame(                     //
    const std::filesystem::path& path)  //
    -> bool;

/**
 * @param key_type The name of the type of SOSD keys (`uint64` or `uint32`).
 * @return The size of keys in bytes.
 * @throw std::invalid_argument if the name is unknown.
 */
[[nodiscard]]
auto ParseSOSDKeyType(          //
    std::string_view key_type)  //
    -> size_t;

/**
 * @brief Load keys from a dataset of the SOSD format.
 *
 * A dataset begins with the number of keys (a 64-bit unsigned integer) and
 * continues with sorted keys, all of which are in little endian. If the path
 * has an extension of Blosc2 frames, this function decompresses the frame,
 * whose type size is the size of keys, into the same layout.
 *
 * @param path The path of a dataset.
 * @param key_size The size of keys in bytes (4 or 8), or zero to use the type
 * size of Blosc2 frames (`kDefaultSOSDKeySize` for uncompressed datasets).
 * @param thread_num The number of threads for loading keys.
 * @return Sorted keys without duplicates.
 * @throw std::invalid_argument if `key_size` is invalid or does not match the
 * type size of a Blosc2 frame.
 * @throw std::runtime_error if the dataset cannot be read, is broken, or has
 * unsorted keys.
 * @note This function removes duplicate keys with a warning.
 */
[[nodiscard]]
auto LoadSOSDKeys(  //
    const std::filesystem::path& path,
    size_t key_size,
    size_t thread_num)  //
    -> std::vector<uint64_t>;

/**
 * @brief Save sorted keys as a dataset of the SOSD format.
 *
 * If the path has an extension of Blosc2 frames, this function compresses the
 * dataset into a contiguous frame by using shuffle, bytedelta, and ZSTD.
 *
 * @param path The path of a dataset to be overwritten.
 * @param keys Sorted keys.
 * @param key_size The size of keys in bytes (4 or 8).
 * @param thread_num The number of threads for compressing keys.
 * @throw std::invalid_argument if `key_size` is invalid or a key does not fit
 * in it.
 * @throw std::runtime_error if the dataset cannot be written.
 */
void SaveSOSDKeys(  //
    const std::filesystem::path& path,
    const std::vector<uint64_t>& keys,
    size_t key_size,
    size_t thread_num);

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_SOSD_HPP_
