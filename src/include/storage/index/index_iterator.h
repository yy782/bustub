//===----------------------------------------------------------------------===//
//
//                         CMU-DB Project (15-445/645)
//                         ***DO NO SHARE PUBLICLY***
//
// Identification: src/include/index/index_iterator.h
//
// Copyright (c) 2018, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
/**
 * index_iterator.h
 * For range scan of b+ tree
 */
#pragma once
#include "storage/page/b_plus_tree_leaf_page.h"

namespace bustub {

#define INDEXITERATOR_TYPE IndexIterator<KeyType, ValueType, KeyComparator>

INDEX_TEMPLATE_ARGUMENTS
class IndexIterator {
 public:
  // you may define your own constructor based on your member variables
  IndexIterator(B_PLUS_TREE_LEAF_PAGE_TYPE *page, int idx, BufferPoolManager *bpm);
  ~IndexIterator() = default;  // NOLINT

  auto IsEnd() -> bool;

  auto operator*() -> const MappingType &;

  auto operator++() -> IndexIterator &;

  auto operator==(const IndexIterator &itr) const -> bool { return cur_page_ == itr.cur_page_ && idx_ == itr.idx_; }

  auto operator!=(const IndexIterator &itr) const -> bool { return !(*this == itr); }

 private:
  // add your own private member variables here
  B_PLUS_TREE_LEAF_PAGE_TYPE *cur_page_;  // 当前遍历到的页
  MappingType pair_;                      // 缓存当前遍历到的键值对
  int idx_;                               // 当前遍历到的索引
  BufferPoolManager *bpm_;                // 缓冲池管理器
  // 当前迭代器是否为空
  auto IsVoid() const -> bool { return cur_page_ == nullptr && idx_ == -1 && bpm_ == nullptr; };
};

}  // namespace bustub
