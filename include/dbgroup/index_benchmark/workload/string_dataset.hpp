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

#ifndef DBGROUP_INDEX_BENCHMARK_WORKLOAD_STRING_DATASET_HPP_
#define DBGROUP_INDEX_BENCHMARK_WORKLOAD_STRING_DATASET_HPP_

// C++ standard libraries
#include <cstddef>
#include <filesystem>
#include <string_view>
#include <vector>

namespace dbgroup::index_bench
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The default level of Zstandard for compressing string datasets.
constexpr int kDefaultZstdLevel = 9;

/*############################################################################*
 * Utility classes
 *############################################################################*/

/**
 * @brief Strings loaded from a text dataset.
 *
 * Each string refers to the internal buffer and is followed by a null
 * character, so it can be copied as a null-terminated key.
 */
struct StringDataset {
  /// @brief A buffer holding null-terminated strings.
  std::vector<char> buffer{};

  /// @brief Strings in the buffer.
  std::vector<std::string_view> strings{};
};

/*############################################################################*
 * Utility functions
 *############################################################################*/

/**
 * @param path The path of a dataset.
 * @retval true if the path has an extension of Zstandard (`.zst`).
 * @retval false otherwise.
 */
[[nodiscard]]
auto IsZstdFile(                        //
    const std::filesystem::path& path)  //
    -> bool;

/**
 * @brief Read lines of a text file, which is decompressed if it is a Zstandard
 * file.
 *
 * This function removes line feeds and carriage returns at the end of lines.
 *
 * @param path The path of a text file.
 * @param has_header Whether the first line is the number of the other lines.
 * @return The lines of the file (without its header).
 * @throw std::runtime_error if the file cannot be read or its header does not
 * match the number of lines.
 */
[[nodiscard]]
auto ReadStringLines(  //
    const std::filesystem::path& path,
    bool has_header)  //
    -> StringDataset;

/**
 * @brief Load keys from a string dataset of the default format.
 *
 * A dataset begins with the number of keys in the first line and continues
 * with sorted keys in the following lines (one key per line). The dataset is
 * decompressed if it is a Zstandard file.
 *
 * @param path The path of a dataset.
 * @param max_size The maximum size of keys including null characters.
 * @return Sorted keys without duplicates.
 * @throw std::runtime_error if the dataset cannot be read, is broken, has
 * empty, unsorted, or long keys.
 * @note This function removes duplicate keys with a warning.
 */
[[nodiscard]]
auto LoadStringKeys(  //
    const std::filesystem::path& path,
    size_t max_size)  //
    -> StringDataset;

/**
 * @brief Save sorted keys as a string dataset of the default format.
 *
 * If the path has an extension of Zstandard, this function compresses the
 * dataset.
 *
 * @param path The path of a dataset to be overwritten.
 * @param keys Sorted keys.
 * @param level The compression level of Zstandard.
 * @param thread_num The number of threads for compressing keys.
 * @throw std::invalid_argument if keys are not sorted, or a key is empty or
 * has a line feed, a carriage return, or a null character.
 * @throw std::runtime_error if the dataset cannot be written.
 */
void SaveStringKeys(  //
    const std::filesystem::path& path,
    const std::vector<std::string_view>& keys,
    int level,
    size_t thread_num);

}  // namespace dbgroup::index_bench

#endif  // DBGROUP_INDEX_BENCHMARK_WORKLOAD_STRING_DATASET_HPP_
