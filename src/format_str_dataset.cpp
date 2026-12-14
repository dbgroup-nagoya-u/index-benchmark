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

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <exception>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>

// external libraries
#include <absl/flags/flag.h>
#include <absl/flags/parse.h>
#include <absl/flags/usage.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/string_dataset.hpp"

/*############################################################################*
 * Command line arguments
 *############################################################################*/

// NOLINTBEGIN(cppcoreguidelines-avoid-non-const-global-variables)

ABSL_FLAG(  //
    int,
    zstd_level,
    ::dbgroup::index_bench::kDefaultZstdLevel,
    "The compression level of Zstandard for output paths ending with .zst.");

ABSL_FLAG(  //
    size_t,
    num_thread,
    0,
    "The number of threads for compressing keys (default: half of logical cores).");

// NOLINTEND(cppcoreguidelines-avoid-non-const-global-variables)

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
  const auto usage = std::string{"Usage: "} + argv[0] + " [options] <input_path> <output_path>";
  absl::SetProgramUsageMessage(
      "Convert a text file of one string per line (without a header) into a string dataset of "
      "the default format: the number of keys in the first line and sorted unique keys in the "
      "following lines. Files ending with .zst are (de)compressed by Zstandard.\n"
      + usage);
  const auto& args = absl::ParseCommandLine(argc, argv);
  if (args.size() != 3) {
    std::cerr << "ERROR: specify an input path and an output path.\n" << usage << "\n";
    return 1;
  }

  try {
    auto thread_num = absl::GetFlag(FLAGS_num_thread);
    if (thread_num == 0) {
      thread_num = std::max<size_t>(std::thread::hardware_concurrency() / 2, 1);
    }

    // sort keys in the byte order and remove empty and duplicate ones
    auto dataset = dbgroup::index_bench::ReadStringLines(args[1], false);
    auto& keys = dataset.strings;
    const auto line_num = keys.size();
    keys.erase(std::remove(keys.begin(), keys.end(), std::string_view{}), keys.end());
    const auto empty_num = line_num - keys.size();
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    const auto dup_num = line_num - empty_num - keys.size();

    dbgroup::index_bench::SaveStringKeys(  //
        args[2], keys, absl::GetFlag(FLAGS_zstd_level), thread_num);

    // report statistics of keys
    size_t max_len = 0;
    size_t long_num = 0;
    for (const auto& key : keys) {
      max_len = std::max(max_len, key.size());
      if (key.size() + 1 > dbgroup::index_bench::kMaxVarLenSize) {
        ++long_num;
      }
    }
    std::cout << "Saved " << keys.size() << " keys to " << args[2] << " (removed " << empty_num
              << " empty and " << dup_num << " duplicate lines).\n"
              << "The longest key has " << max_len << " bytes.\n";
    if (long_num > 0) {
      std::cerr << "WARNING: " << long_num << " keys require INDEX_BENCH_MAX_VARLEN_DATA_SIZE of "
                << "at least " << max_len + 1 << " (currently "
                << dbgroup::index_bench::kMaxVarLenSize << ", including a null character).\n";
    }
  } catch (const std::exception& e) {
    std::cerr << "ERROR: " << e.what() << "\n";
    return 1;
  }

  return 0;
}
