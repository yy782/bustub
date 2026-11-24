//===----------------------------------------------------------------------===//
//
//                         CMU-DB Project (15-445/645)
//                         ***DO NO SHARE PUBLICLY***
//
// Identification: src/include/index/b_plus_tree.h
//
// Copyright (c) 2018, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
#pragma once

#include <queue>
#include <string>
#include <vector>

#include "concurrency/transaction.h"
#include "storage/index/index_iterator.h"
#include "storage/page/b_plus_tree_internal_page.h"
#include "storage/page/b_plus_tree_leaf_page.h"

namespace bustub {

#define BPLUSTREE_TYPE BPlusTree<KeyType, ValueType, KeyComparator>
// 用于修改页面父结点的辅助宏
// !此处是一个关键的性能瓶颈，在分裂/合并页面时频繁的获取并修改子页面会导致很大的开销，但为了维持程序的正确性和简洁性，暂时不做改动
#define MODIFY_PARENT(page_id, parent_id)                                                                      \
  reinterpret_cast<BPlusTreePage *>(buffer_pool_manager_->FetchPage((page_id)))->SetParentPageId((parent_id)); \
  buffer_pool_manager_->UnpinPage((page_id), true);  // 解锁（修改后一定为脏页）
// 根据访问模式对页面加锁
#define LOCK_PAGE(page, mode)                                   \
  {                                                             \
    auto *pg = reinterpret_cast<Page *>((page));                \
    (mode) == AccessMode::SEARCH ? pg->RLatch() : pg->WLatch(); \
  }
// 根据访问模式解除相应的锁并释放页面
#define RELEASE_PAGE(page, mode, is_dirty)                          \
  {                                                                 \
    auto *pg = reinterpret_cast<Page *>((page));                    \
    (mode) == AccessMode::SEARCH ? pg->RUnlatch() : pg->WUnlatch(); \
    buffer_pool_manager_->UnpinPage(pg->GetPageId(), (is_dirty));   \
  }
// 解除页面的读锁并释放页面
#define RELEASE_PAGE_R(page, is_dirty)          \
  reinterpret_cast<Page *>((page))->RUnlatch(); \
  buffer_pool_manager_->UnpinPage((page)->GetPageId(), (is_dirty));
// 解除页面的写锁并释放页面
#define RELEASE_PAGE_W(page, is_dirty)          \
  reinterpret_cast<Page *>((page))->WUnlatch(); \
  buffer_pool_manager_->UnpinPage((page)->GetPageId(), (is_dirty));

/**
 * Main class providing the API for the Interactive B+ Tree.
 *
 * Implementation of simple b+ tree data structure where internal pages direct
 * the search and leaf pages contain actual data.
 * (1) We only support unique key
 * (2) support insert & remove
 * (3) The structure should shrink and grow dynamically
 * (4) Implement index iterator for range scan
 */
INDEX_TEMPLATE_ARGUMENTS
class BPlusTree {
  using InternalPage = BPlusTreeInternalPage<KeyType, page_id_t, KeyComparator>;
  using LeafPage = BPlusTreeLeafPage<KeyType, ValueType, KeyComparator>;

 public:
  explicit BPlusTree(std::string name, BufferPoolManager *buffer_pool_manager, const KeyComparator &comparator,
                     int leaf_max_size = LEAF_PAGE_SIZE, int internal_max_size = INTERNAL_PAGE_SIZE);

  // Returns true if this B+ tree has no keys and values.
  auto IsEmpty() const -> bool;

  // Insert a key-value pair into this B+ tree.
  auto Insert(const KeyType &key, const ValueType &value, Transaction *transaction = nullptr) -> bool;

  // Remove a key and its value from this B+ tree.
  void Remove(const KeyType &key, Transaction *transaction = nullptr);

  // return the value associated with a given key
  auto GetValue(const KeyType &key, std::vector<ValueType> *result, Transaction *transaction = nullptr) -> bool;

  // return the page id of the root node
  auto GetRootPageId() -> page_id_t;

  // index iterator
  auto Begin() -> INDEXITERATOR_TYPE;
  auto Begin(const KeyType &key) -> INDEXITERATOR_TYPE;
  auto End() -> INDEXITERATOR_TYPE;

  // print the B+ tree
  void Print(BufferPoolManager *bpm);

  // draw the B+ tree
  void Draw(BufferPoolManager *bpm, const std::string &outf);

  // read data from file and insert one by one
  void InsertFromFile(const std::string &file_name, Transaction *transaction = nullptr);

  // read data from file and remove one by one
  void RemoveFromFile(const std::string &file_name, Transaction *transaction = nullptr);

 private:
  // 访问模式，用于作为并发访问时的上锁的依据
  enum class AccessMode { SEARCH, INSERT, REMOVE };

  void UpdateRootPageId(int insert_record = 0);

  /* Debug Routines for FREE!! */
  void ToGraph(BPlusTreePage *page, BufferPoolManager *bpm, std::ofstream &out) const;

  void ToString(BPlusTreePage *page, BufferPoolManager *bpm) const;

  auto BinSearchPage(InternalPage *page, const KeyType &key) const -> int;

  auto BinSearchPage(LeafPage *page, const KeyType &key) const -> int;

  auto FindLeafPage(const KeyType &key, Transaction *transaction, AccessMode mode) -> LeafPage *;

  auto OptimismFindLeafPage(const KeyType &key, AccessMode mode) -> LeafPage *;

  void InsertInternal(page_id_t page_id, KeyType key, page_id_t lchi, page_id_t rchi);

  void Adjust(LeafPage *cur, Transaction *transaction);

  void Adjust(InternalPage *cur, Transaction *transaction);

  inline auto IsSafe(LeafPage *page, AccessMode mode) const -> bool;

  inline void ReleaseAllPages(Transaction *transaction);  // 释放线程持有的所有锁

  // member variable
  std::string index_name_;
  std::atomic<page_id_t> root_page_id_;  // 原子变量保护对共享内容根ID的并发访问
  BufferPoolManager *buffer_pool_manager_;
  KeyComparator comparator_;
  std::mutex root_latch_;    // 保护对根的并发访问，只有当根安全时才会被释放
  page_id_t begin_page_id_;  // 起始页ID，用于迭代器范围扫描
  // 这三个变量创建后不会再发生改变
  const int leaf_max_size_;
  const int internal_max_size_;
  const INDEXITERATOR_TYPE void_iterator_;  // 空迭代器，用于End()函数
};

}  // namespace bustub
