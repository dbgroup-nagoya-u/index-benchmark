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
#include <array>
#include <cstddef>
#include <exception>
#include <iostream>
#include <utility>
#include <vector>

// local sources
#include "dbgroup/index_benchmark/workload/string_dataset.hpp"

auto
main(  //
    int argc,
    char** argv)  //
    -> int
{
  if (argc != 2) {
    std::cerr << "This binary requires a path of a string dataset (the default format).\n";
    return 1;
  }

  // lengths of keys including null characters
  std::vector<size_t> lengths{};
  try {
    const auto& dataset = dbgroup::index_bench::ReadStringLines(argv[1], true);
    lengths.reserve(dataset.strings.size());
    for (const auto& key : dataset.strings) {
      lengths.emplace_back(key.size() + 1);
    }
  } catch (const std::exception& e) {
    std::cerr << "ERROR: " << e.what() << "\n";
    return 1;
  }

  const auto n = lengths.size();
  if (n == 0) {
    std::cerr << "The dataset has no rows.\n";
    return 1;
  }
  std::sort(lengths.begin(), lengths.end());
  // percentiles of lengths output between the minimum and the maximum
  constexpr std::array<std::pair<const char*, double>, 6> kPercentiles{{
      {"p25", 0.25},
      {"p50", 0.50},
      {"p75", 0.75},
      {"p90", 0.90},
      {"p95", 0.95},
      {"p99", 0.99},
  }};
  std::cout << "# of rows: " << n << "\n"
            << "length: " << "\n"
            << "  min: " << lengths.front() << "\n";
  for (const auto& [label, quantile] : kPercentiles) {
    const auto pos = static_cast<size_t>(static_cast<double>(n) * quantile);
    std::cout << "  " << label << ": " << lengths[pos] << "\n";
  }
  std::cout << "  max: " << lengths.back() << "\n";
  return 0;
}
