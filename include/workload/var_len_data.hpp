/*
 * Copyright 2021 Database Group, Nagoya University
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

#ifndef INDEX_BENCHMARK_WORKLOAD_VAR_LEN_DATA_HPP_
#define INDEX_BENCHMARK_WORKLOAD_VAR_LEN_DATA_HPP_

// C++ standard libraries
#include <array>
#include <bit>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <utility>

// external C++ libraries
#include <dbgroup/constants.hpp>

namespace dbgroup::index_bench
{
/**
 * @brief A class for representing variable-length data.
 *
 */
struct alignas(kWordSize) VarLenData {
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr VarLenData() noexcept = default;

  /**
   * @param src A source string.
   */
  explicit VarLenData(  //
      const std::string_view src)
      : len_{static_cast<uint16_t>(src.length())}
  {
    auto* data = Alloc();
    std::memcpy(data, src.data(), src.length());
  }

  /**
   * @param src A source address.
   * @param len The length of source data.
   */
  VarLenData(  //
      const void* const src,
      const size_t len) noexcept
      : len_{static_cast<uint16_t>(len)}
  {
    auto* data = Alloc();
    std::memcpy(data, src, len);
  }

  VarLenData(  //
      VarLenData&& obj) noexcept
      : len_{obj.len_}
      , has_ptr_{obj.has_ptr_}
  {
    std::memcpy(data_, &obj.data_, kInlinableLen);
    obj.len_ = 0;
    obj.has_ptr_ = 0;
  }

  auto
  operator=(                      //
      VarLenData&& obj) noexcept  //
      -> VarLenData&
  {
    if (this == &obj) return *this;

    if (has_ptr_) {
      delete[] GetData();
    }
    len_ = obj.len_;
    has_ptr_ = obj.has_ptr_;
    std::memcpy(data_, &obj.data_, kInlinableLen);
    obj.len_ = 0;
    obj.has_ptr_ = 0;

    return *this;
  }

  // forbit copying
  VarLenData(const VarLenData&) = delete;
  auto operator=(const VarLenData&) -> VarLenData& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Release the heap region if allocated.
   *
   */
  ~VarLenData()
  {
    if (has_ptr_) {
      delete[] GetData();
    }
  }

  /*##########################################################################*
   * Public operators
   *##########################################################################*/

  /**
   * @param rhs Data to be compared.
   * @return The lexicographical order of this and `rhs`.
   */
  auto
  operator<=>(                               //
      const VarLenData& rhs) const noexcept  //
      -> std::strong_ordering
  {
    return GetView() <=> rhs.GetView();
  }

  /**
   * @param rhs Data to be compared.
   * @retval true if this is equal to `rhs`.
   * @retval false otherwise.
   */
  auto
  operator==(                                //
      const VarLenData& rhs) const noexcept  //
      -> bool
  {
    return GetView() == rhs.GetView();
  }

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @retval 1st: A pointer to stored data.
   * @retval 2nd: The length of the data.
   */
  [[nodiscard]]
  auto
  Get() const noexcept  //
      -> std::pair<const char*, size_t>
  {
    return {GetData(), static_cast<size_t>(len_)};
  }

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The maximum length of inlined data.
  static constexpr auto kInlinableLen = 30;

  /// @brief The word-aligned position of a heap pointer in `data_`.
  static constexpr auto kPtrPos = 6;

  /*##########################################################################*
   * Internal type aliases
   *##########################################################################*/

  /// @brief The byte representation of a heap pointer.
  using PtrBytes = std::array<char, sizeof(char*)>;

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Allocate a heap region if the data cannot be inlined.
   *
   * @return A pointer to a region for storing data.
   */
  auto
  Alloc()  //
      -> char*
  {
    if (!has_ptr_) return data_;

    auto* data = new char[len_];
    const auto& bytes = std::bit_cast<PtrBytes>(data);
    std::memcpy(&data_[kPtrPos], bytes.data(), bytes.size());
    return data;
  }

  /**
   * @return A pointer to stored data.
   */
  [[nodiscard]]
  auto
  GetData() const noexcept  //
      -> const char*
  {
    if (!has_ptr_) return data_;

    PtrBytes bytes{};
    std::memcpy(bytes.data(), &data_[kPtrPos], bytes.size());
    return std::bit_cast<const char*>(bytes);
  }

  /**
   * @return A view of stored data.
   */
  [[nodiscard]]
  auto
  GetView() const noexcept  //
      -> std::string_view
  {
    return {GetData(), static_cast<size_t>(len_)};
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The length of data.
  uint16_t len_ : 15 {};

  /// @brief A flag for indicating data is stored in a heap region.
  uint16_t has_ptr_ : 1 {len_ > kInlinableLen};

  /// @brief Inlined data or a pointer to a heap region.
  char data_[kInlinableLen] = {};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_WORKLOAD_VAR_LEN_DATA_HPP_
