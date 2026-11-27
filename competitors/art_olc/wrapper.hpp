/*
 * Copyright 2023 Database Group, Nagoya University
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

#ifndef INDEX_BENCHMARK_COMPETITORS_ART_OLC_WRAPPER_HPP_
#define INDEX_BENCHMARK_COMPETITORS_ART_OLC_WRAPPER_HPP_

// C++ standard libraries
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <new>
#include <type_traits>

// external libraries
#include <Key.h>
#include <Tree.h>

// external C++ libraries
#include <dbgroup/index/utility.hpp>

// local sources
#include "common.hpp"
#include "wrappers/utility.hpp"

namespace dbgroup::index_bench
{
/**
 * @brief A wrapper class of ART with optimistic lock coupling.
 *
 * ART-OLC stores only tuple IDs (TIDs) in its leaves and assumes that original
 * keys can be loaded from TIDs. This wrapper uses the address of a record that
 * holds a key and its payload as a TID. Records are carved out of thread-local
 * chunks and released all at once when this wrapper is destroyed.
 *
 * @tparam KeyT A class of keys.
 * @tparam Payload A class of payloads.
 * @tparam Comp A comparator class for keys (unused).
 */
template <class KeyT, class Payload, class Comp = std::less<KeyT>>
class ARTOLCWrapper
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Index = ::ART_OLC::Tree;
  using ARTKey = ::Key;  // ART's key type

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /// @brief A class of keys.
  using KeyType = KeyT;

  /// @brief A class of payloads.
  using PayloadType = Payload;

  /// @brief A buffer for receiving payloads from this index.
  using PayloadBuf = ::dbgroup::index_bench::PayloadBuf<Payload>;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  ARTOLCWrapper() = default;

  ARTOLCWrapper(const ARTOLCWrapper&) = delete;
  ARTOLCWrapper(ARTOLCWrapper&&) = delete;

  auto operator=(const ARTOLCWrapper&) -> ARTOLCWrapper& = delete;
  auto operator=(ARTOLCWrapper&&) -> ARTOLCWrapper& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~ARTOLCWrapper() = default;

  /*##########################################################################*
   * Public read/write APIs
   *##########################################################################*/

  /**
   * @brief Read the payload of a given key.
   *
   * @param key A target key.
   * @param key_len The length of the key.
   * @param out A buffer for receiving the payload.
   * @retval true if the key exists.
   * @retval false otherwise.
   */
  auto
  Read(  //
      const KeyT& key,
      const size_t key_len,
      PayloadBuf* const out)  //
      -> bool
  {
    auto&& ti = index_.getThreadInfo();
    const auto tid = index_.lookup(ToARTKey(key, key_len), ti);
    if (tid == 0) return false;
    CopyToPayloadBuf(ToRecord(tid)->payload.load(std::memory_order_acquire), out);
    return true;
  }

  /**
   * @brief Write a given key/payload pair blindly.
   *
   * An existing record is updated in place, so that concurrent readers never
   * access released records.
   *
   * @param key A target key.
   * @param key_len The length of the key.
   * @param payload A payload to be written.
   * @param pay_len The length of the payload (unused).
   * @param merger A function for merging payloads (unused).
   * @note This wrapper does not support merging payloads via `merger`.
   */
  void
  Write(  //
      const KeyT& key,
      const size_t key_len,
      const Payload& payload,
      [[maybe_unused]] const size_t pay_len,
      [[maybe_unused]] index::Merger<Payload, Payload> merger = nullptr)
  {
    auto&& ti = index_.getThreadInfo();
    const auto& art_key = ToARTKey(key, key_len);
    if (const auto tid = index_.lookup(art_key, ti); tid != 0) {
      ToRecord(tid)->payload.store(payload, std::memory_order_release);
      return;
    }

    // NOTE: if other threads insert the same key concurrently, ART overwrites
    // the leaf and an unreferenced record remains in a chunk until destruction.
    auto* rec = CreateRecord(art_key, payload);
    index_.insert(art_key, std::bit_cast<TID>(rec), ti);
  }

 private:
  /*##########################################################################*
   * Internal types
   *##########################################################################*/

  /**
   * @brief A record referred by ART's leaves, followed by key bytes.
   *
   */
  struct Record {
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    /**
     * @param payload An initial payload.
     * @param len The length of a key.
     */
    Record(  //
        const Payload& payload,
        const uint32_t len) noexcept
        : payload{payload}
        , key_len{len}
    {
    }

    Record(const Record&) = delete;
    Record(Record&&) = delete;

    auto operator=(const Record&) -> Record& = delete;
    auto operator=(Record&&) -> Record& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~Record() = default;

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @return The address of key bytes following this record.
     */
    [[nodiscard]]
    auto
    GetKey() const noexcept  //
        -> char*
    {
      return std::bit_cast<char*>(this + 1);
    }

    /*########################################################################*
     * Public member variables
     *########################################################################*/

    /// @brief The current payload.
    std::atomic<Payload> payload;

    /// @brief The length of a key.
    uint32_t key_len;
  };

  /**
   * @brief A chunk that the current thread uses for creating records.
   *
   */
  struct LocalChunk {
    /// @brief The ID of a wrapper that owns this chunk.
    size_t owner{};

    /// @brief The head of a free region.
    std::byte* head{};

    /// @brief The end of this chunk.
    std::byte* end{};
  };

  /**
   * @brief A lock-free list of chunks for records.
   *
   * Chunks are only pushed until destruction, so this list is free from the
   * ABA problem.
   */
  class ChunkList
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    ChunkList() = default;

    ChunkList(const ChunkList&) = delete;
    ChunkList(ChunkList&&) = delete;

    auto operator=(const ChunkList&) -> ChunkList& = delete;
    auto operator=(ChunkList&&) -> ChunkList& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Release all the registered chunks.
     *
     */
    ~ChunkList()
    {
      auto* hdr = head_.load(std::memory_order_acquire);
      while (hdr) {
        auto* next = hdr->next;
        delete[] std::bit_cast<std::byte*>(hdr);
        hdr = next;
      }
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @brief Allocate a new chunk and register it for releasing.
     *
     * @return The head of a free region in the allocated chunk.
     */
    auto
    Alloc()  //
        -> std::byte*
    {
      auto* raw = new std::byte[kChunkSize];
      auto* hdr = new (raw) ChunkHeader{head_.load(std::memory_order_relaxed)};
      while (!head_.compare_exchange_weak(hdr->next, hdr,  //
                                          std::memory_order_release, std::memory_order_relaxed)) {
        // `hdr->next` has been updated with the current head
      }
      return raw + kHeaderSize;
    }

   private:
    /*########################################################################*
     * Internal types
     *########################################################################*/

    /**
     * @brief A header embedded at the head of each chunk.
     *
     */
    struct ChunkHeader {
      /// @brief The next chunk.
      ChunkHeader* next;
    };

    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The most recently registered chunk.
    std::atomic<ChunkHeader*> head_{nullptr};
  };

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The size of each chunk for records in bytes.
  static constexpr size_t kChunkSize = 1UL << 20UL;

  /// @brief The alignment of records.
  static constexpr size_t kRecAlign = alignof(Record);

  /// @brief The size of a chunk header, aligned for records.
  static constexpr size_t kHeaderSize = (sizeof(void*) + kRecAlign - 1) & ~(kRecAlign - 1);

  /*##########################################################################*
   * Internal utility functions
   *##########################################################################*/

  /**
   * @param tid A tuple ID (i.e., the address of a record).
   * @return The record of the given tuple ID.
   */
  static auto
  ToRecord(                    //
      const TID tid) noexcept  //
      -> Record*
  {
    return std::bit_cast<Record*>(tid);
  }

  /**
   * @brief Load the original key of a given tuple ID.
   *
   * @param tid A tuple ID (i.e., the address of a record).
   * @param key A destination of the loaded key.
   */
  static void
  LoadKey(  //
      TID tid,
      ARTKey& key)
  {
    const auto* rec = ToRecord(tid);
    key.set(rec->GetKey(), rec->key_len);
  }

  /**
   * @param key A source key.
   * @param key_len The length of the key.
   * @return The given key in ART's format.
   */
  static auto
  ToARTKey(  //
      const KeyT& key,
      const size_t key_len)  //
      -> ARTKey
  {
    // use the fixed length for non-pointer keys to avoid out-of-bounds reads
    const auto len = std::is_pointer_v<KeyT> ? key_len : sizeof(KeyT);
    ARTKey ret{};
    ret.set(index::ConvertToBinaryData<KeyT, char>(key), len);
    return ret;
  }

  /**
   * @brief Create a record in the chunk of the current thread.
   *
   * @param key A key in ART's format.
   * @param payload An initial payload.
   * @return The created record.
   */
  auto
  CreateRecord(  //
      const ARTKey& key,
      const Payload& payload)  //
      -> Record*
  {
    const auto key_len = key.getKeyLen();
    const auto size = (sizeof(Record) + key_len + kRecAlign - 1) & ~(kRecAlign - 1);

    auto& chunk = tls_chunk;
    if (chunk.owner != id_ || chunk.head + size > chunk.end) [[unlikely]] {
      // the previous chunk belongs to this or a destroyed wrapper
      auto* head = chunks_.Alloc();
      chunk = LocalChunk{id_, head, head + (kChunkSize - kHeaderSize)};
    }

    auto* rec = new (chunk.head) Record{payload, key_len};
    std::memcpy(rec->GetKey(), &key[0], key_len);
    chunk.head += size;
    return rec;
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(  //
      kChunkSize >= kHeaderSize + sizeof(Record) + kMaxVarLenSize + kRecAlign,
      "Each chunk must be able to hold the largest record.");

  static_assert(  //
      __STDCPP_DEFAULT_NEW_ALIGNMENT__ >= kRecAlign,
      "Chunks must be aligned for records.");

  /*##########################################################################*
   * Internal static variables
   *##########################################################################*/

  /// @brief The ID of the next wrapper.
  static inline std::atomic<size_t> next_id{1};  // NOLINT

  /// @brief The chunk used by the current thread.
  static inline thread_local LocalChunk tls_chunk{};  // NOLINT

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The unique ID of this wrapper.
  const size_t id_{next_id.fetch_add(1, std::memory_order_relaxed)};

  /// @brief Allocated chunks, released after the wrapped index.
  ChunkList chunks_{};

  /// @brief The wrapped index.
  Index index_{LoadKey};
};

}  // namespace dbgroup::index_bench

#endif  // INDEX_BENCHMARK_COMPETITORS_ART_OLC_WRAPPER_HPP_
