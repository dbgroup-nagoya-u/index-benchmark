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
#include <cstdint>
#include <exception>
#include <iostream>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

// external libraries
#include <absl/flags/flag.h>
#include <absl/flags/parse.h>
#include <absl/flags/usage.h>
#include <yaml-cpp/yaml.h>

// local sources
#include "dbgroup/index_benchmark/common.hpp"
#include "dbgroup/index_benchmark/workload/key_space.hpp"
#include "dbgroup/index_benchmark/workload/sosd.hpp"
#include "dbgroup/index_benchmark/workload/yaml_include.hpp"

/*############################################################################*
 * Command line arguments
 *############################################################################*/

// NOLINTBEGIN(cppcoreguidelines-avoid-non-const-global-variables)

ABSL_FLAG(  //
    std::optional<uint64_t>,
    seed,
    std::nullopt,
    "A random seed for generating or selecting keys (random if not specified).");

ABSL_FLAG(  //
    size_t,
    num_thread,
    0,
    "The number of threads for generating, loading, and compressing keys "
    "(default: half of logical cores).");

ABSL_FLAG(  //
    std::string,
    key_type,
    "uint64",
    "The type of saved keys (uint64 or uint32).");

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
  const auto usage = std::string{"Usage: "} + argv[0] + " [options] <yaml> <output_path>";
  absl::SetProgramUsageMessage(
      "Save integer keys of a workload (or a dataset section only) as an SOSD dataset, which is "
      "compressed by Blosc2 if the output path ends with .b2frame or .b2f.\n"
      + usage);
  const auto& args = absl::ParseCommandLine(argc, argv);
  if (args.size() != 3) {
    std::cerr << "ERROR: specify a YAML file and an output path.\n" << usage << "\n";
    return 1;
  }

  try {
    const auto& seed_flag = absl::GetFlag(FLAGS_seed);
    const auto seed = seed_flag ? *seed_flag : std::random_device{}();
    auto thread_num = absl::GetFlag(FLAGS_num_thread);
    if (thread_num == 0) {
      thread_num = std::max<size_t>(std::thread::hardware_concurrency() / 2, 1);
    }
    const auto key_size = dbgroup::index_bench::ParseSOSDKeyType(absl::GetFlag(FLAGS_key_type));

    // accept a workload file or a dataset section only
    const auto& root = dbgroup::index_bench::LoadYAMLFile(args[1]);
    const auto& dataset = root["dataset"] ? root["dataset"] : root;
    if (dataset["type"].as<std::string>() != "integer") {
      throw std::runtime_error{"Only integer keys can be saved as SOSD datasets."};
    }
    const auto& key_space = dbgroup::index_bench::CreateKeySpace<dbgroup::index_bench::UIntKey>(
        dataset, seed, thread_num);
    std::vector<uint64_t> keys(key_space->Size());
    for (size_t i = 0; i < keys.size(); ++i) {
      keys[i] = key_space->GetKey(i).first;
    }

    dbgroup::index_bench::SaveSOSDKeys(args[2], keys, key_size, thread_num);
    std::cout << "Saved " << keys.size() << " keys (seed: " << seed << ") to " << args[2] << "\n";
  } catch (const std::exception& e) {
    std::cerr << "ERROR: " << e.what() << "\n";
    return 1;
  }

  return 0;
}
