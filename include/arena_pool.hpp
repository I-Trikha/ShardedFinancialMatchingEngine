#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <new>
#include <vector>

namespace nexus {

// ============================================================================
// LOCK-FREE THREAD-LOCAL ARENA MEMORY POOL
//   - Pre-reserves one contiguous aligned slab on the heap at startup
//   - Bump-pointer fast path for initial fills (sequential cache locality)
//   - O(1) freelist recycling after deallocations
//   - Zero mutexes: each ShardWorker owns its own ArenaPool
// ============================================================================
template <typename T>
class ArenaPool {
private:
    size_t   capacity_;
    uint8_t* storage_   = nullptr;
    size_t   bump_      = 0;
    size_t   free_top_  = 0;
    size_t   in_use_    = 0;
    size_t   peak_use_  = 0;
    std::vector<uint32_t> freelist_;

public:
    explicit ArenaPool(size_t capacity)
        : capacity_(capacity), freelist_(capacity) {
        if (capacity_ > 0) {
            storage_ = static_cast<uint8_t*>(
                ::operator new(sizeof(T) * capacity_, std::align_val_t{alignof(T)})
            );
        }
    }

    ~ArenaPool() {
        if (storage_) {
            ::operator delete(storage_, std::align_val_t{alignof(T)});
            storage_ = nullptr;
        }
    }

    ArenaPool(const ArenaPool&) = delete;
    ArenaPool& operator=(const ArenaPool&) = delete;

    ArenaPool(ArenaPool&& other) noexcept
        : capacity_(other.capacity_),
          storage_(other.storage_),
          bump_(other.bump_),
          free_top_(other.free_top_),
          in_use_(other.in_use_),
          peak_use_(other.peak_use_),
          freelist_(std::move(other.freelist_)) {
        other.storage_ = nullptr;
        other.capacity_ = 0;
    }

    T* allocate() noexcept {
        uint32_t slot = 0;
        if (free_top_ > 0) {
            slot = freelist_[--free_top_];
        } else if (bump_ < capacity_) {
            slot = static_cast<uint32_t>(bump_++);
        } else {
            return nullptr;
        }
        ++in_use_;
        if (in_use_ > peak_use_) peak_use_ = in_use_;
        return reinterpret_cast<T*>(storage_ + static_cast<size_t>(slot) * sizeof(T));
    }

    void deallocate(T* ptr) noexcept {
        if (!ptr) return;
        const auto* raw = reinterpret_cast<const uint8_t*>(ptr);
        assert(raw >= storage_ && raw < storage_ + capacity_ * sizeof(T));
        const size_t offset = static_cast<size_t>(raw - storage_);
        assert(offset % sizeof(T) == 0);
        const uint32_t slot = static_cast<uint32_t>(offset / sizeof(T));
        assert(free_top_ < capacity_);
        freelist_[free_top_++] = slot;
        if (in_use_ > 0) --in_use_;
    }

    size_t capacity()  const noexcept { return capacity_; }
    size_t in_use()    const noexcept { return in_use_; }
    size_t available() const noexcept { return capacity_ - in_use_; }
    size_t peak_use()  const noexcept { return peak_use_; }
};

} // namespace nexus
