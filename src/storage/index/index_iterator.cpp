/**
 * index_iterator.cpp
 */
#include <cassert>

#include "storage/index/index_iterator.h"

namespace bustub {

/*
 * NOTE: you can change the destructor/constructor method here
 * set your own input parameters
 */
INDEX_TEMPLATE_ARGUMENTS
INDEXITERATOR_TYPE::IndexIterator(B_PLUS_TREE_LEAF_PAGE_TYPE *page, int idx, BufferPoolManager *bpm)
    : cur_page_(page), idx_(idx), bpm_(bpm) {}

INDEX_TEMPLATE_ARGUMENTS
auto INDEXITERATOR_TYPE::IsEnd() -> bool {
  return cur_page_->GetNextPageId() == INVALID_PAGE_ID && idx_ == cur_page_->GetSize() - 1;
}

INDEX_TEMPLATE_ARGUMENTS
auto INDEXITERATOR_TYPE::operator*() -> const MappingType & {
  return cur_page_ == nullptr ? pair_ : pair_ = cur_page_->KVPairAt(idx_);
}

INDEX_TEMPLATE_ARGUMENTS
auto INDEXITERATOR_TYPE::operator++() -> INDEXITERATOR_TYPE & {
  if (IsEnd()) {  // 遍历到末尾时返回空迭代器
    bpm_->UnpinPage(cur_page_->GetPageId(), false);
    cur_page_ = nullptr;
    idx_ = -1;
    bpm_ = nullptr;
  } else if (idx_ == cur_page_->GetSize() - 1) {  // 到达当前页末尾，需要遍历下一页
    auto next_page = reinterpret_cast<B_PLUS_TREE_LEAF_PAGE_TYPE *>(bpm_->FetchPage(cur_page_->GetNextPageId()));
    bpm_->UnpinPage(cur_page_->GetPageId(), false);
    cur_page_ = next_page;
    idx_ = 0;
  } else if (!IsVoid()) {
    idx_++;
  }
  return *this;
}

template class IndexIterator<GenericKey<4>, RID, GenericComparator<4>>;

template class IndexIterator<GenericKey<8>, RID, GenericComparator<8>>;

template class IndexIterator<GenericKey<16>, RID, GenericComparator<16>>;

template class IndexIterator<GenericKey<32>, RID, GenericComparator<32>>;

template class IndexIterator<GenericKey<64>, RID, GenericComparator<64>>;

}  // namespace bustub
