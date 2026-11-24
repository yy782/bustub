//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// extendible_hash_table.cpp
//
// Identification: src/container/hash/extendible_hash_table.cpp
//
// Copyright (c) 2022, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <cassert>
#include <cstdlib>
#include <functional>
#include <list>
#include <utility>

#include "container/hash/extendible_hash_table.h"
#include "storage/page/page.h"

#define bits(x, n) ((x) & ((1 << (n)) - 1))  // 获取x最低n位

namespace bustub {

template <typename K, typename V>
ExtendibleHashTable<K, V>::ExtendibleHashTable(size_t bucket_size)
    : global_depth_(0), bucket_size_(bucket_size), num_buckets_(1) {
  dir_.resize(1, std::make_shared<Bucket>(bucket_size));
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::IndexOf(const K &key) -> size_t {
  int mask = (1 << global_depth_) - 1;
  return std::hash<K>()(key) & mask;
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::GetGlobalDepth() const -> int {
  std::shared_lock lock(latch_);
  return GetGlobalDepthInternal();
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::GetGlobalDepthInternal() const -> int {
  return global_depth_;
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::GetLocalDepth(int dir_index) const -> int {
  std::shared_lock lock(latch_);
  return GetLocalDepthInternal(dir_index);
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::GetLocalDepthInternal(int dir_index) const -> int {
  return dir_[dir_index]->GetDepth();
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::GetNumBuckets() const -> int {
  std::shared_lock lock(latch_);
  return GetNumBucketsInternal();
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::GetNumBucketsInternal() const -> int {
  return num_buckets_;
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::Find(const K &key, V &value) -> bool {
  std::shared_lock lock(latch_);  // 读操作
  return dir_[IndexOf(key)]->Find(key, value);
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::Remove(const K &key) -> bool {
  std::unique_lock lock(latch_);  // 写操作
  return dir_[IndexOf(key)]->Remove(key);
}

template <typename K, typename V>
void ExtendibleHashTable<K, V>::Insert(const K &key, const V &value) {
  std::unique_lock lock(latch_);  // 写操作
  // 插入失败时，目标桶已满，重复以下步骤：判断->倍增(取决于判断结果)->分离
  while (!dir_[IndexOf(key)]->Insert(key, value)) {
    int k = IndexOf(key);
    // 全局深度等于当前桶深度时需要扩容dir大小
    if (global_depth_ == GetLocalDepthInternal(k)) {
      global_depth_++;  // 增加全局深度
      // 目录大小翻倍，并使得新增目录条目指向原二分之一大小位置的桶
      dir_.resize(1 << global_depth_, nullptr);
      for (size_t i = dir_.size() >> 1; i < dir_.size(); i++) {
        dir_[i] = dir_[i - (dir_.size() >> 1)];
      }
    }
    dir_[k]->IncrementDepth();  // 增加该桶的深度（即桶内元素最低相同位数）
    // 分离所有最低d位已经与k不相同的dir条目，所有分离桶的深度要与桶k保持一致
    for (int d = GetLocalDepthInternal(k), i = bits(k, d - 1); i < 1 << global_depth_;
         i += (1 << (d - 1))) {                  // i遍历所有可能指向k的条目
      if (i == k || bits(i, d) == bits(k, d)) {  // 跳过无需被分离的条目
        continue;
      }
      if (i >> d == 0) {  // i是符合当前深度的第一个条目，由此创建新桶
        dir_[i] = std::make_shared<Bucket>(bucket_size_, d);
        num_buckets_++;  // 分离出了一个新桶
      } else {           // 指向前面的条目已创建的桶
        dir_[i] = dir_[bits(i, d)];
      }
    }
    RedistributeBucket(dir_[k]);  // 重新分配已满的桶k中的元素
  }
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::RedistributeBucket(std::shared_ptr<Bucket> bucket) -> void {
  std::map<K, V> &entries = bucket->GetItems();
  std::map<K, V> tmp;
  for (auto &entry : entries) {  // 重新分配entries中的元素
    int k = IndexOf(entry.first);
    if (dir_[k] != bucket) {
      dir_[k]->Insert(entry.first, entry.second);
    } else {
      tmp[entry.first] = entry.second;
    }
  }
  entries = std::move(tmp);
}

//===--------------------------------------------------------------------===//
// Bucket
//===--------------------------------------------------------------------===//
template <typename K, typename V>
ExtendibleHashTable<K, V>::Bucket::Bucket(size_t array_size, int depth) : size_(array_size), depth_(depth) {}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::Bucket::Find(const K &key, V &value) -> bool {
  if (entries_.find(key) == entries_.end()) {
    return false;
  }
  value = entries_[key];
  return true;
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::Bucket::Remove(const K &key) -> bool {
  if (entries_.find(key) == entries_.end()) {
    return false;
  }
  entries_.erase(key);
  return true;
}

template <typename K, typename V>
auto ExtendibleHashTable<K, V>::Bucket::Insert(const K &key, const V &value) -> bool {
  if (IsFull()) {
    return false;
  }
  entries_[key] = value;
  return true;
}

template class ExtendibleHashTable<page_id_t, Page *>;
template class ExtendibleHashTable<Page *, std::list<Page *>::iterator>;
template class ExtendibleHashTable<int, int>;
// test purpose
template class ExtendibleHashTable<int, std::string>;
template class ExtendibleHashTable<int, std::list<int>::iterator>;

}  // namespace bustub
