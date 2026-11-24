//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// buffer_pool_manager_instance.cpp
//
// Identification: src/buffer/buffer_pool_manager.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "buffer/buffer_pool_manager_instance.h"

#include "common/exception.h"
#include "common/macros.h"

#define page_id_invalid(page_id, frame_id) \
  (((page_id) == INVALID_PAGE_ID) || (!page_table_->Find((page_id), (frame_id))))

// 将写回数据页和重置脏标识的操作封装成宏
#define write_back(page)                                         \
  disk_manager_->WritePage((page)->page_id_, (page)->GetData()); \
  (page)->is_dirty_ = false;  // 重新设置脏标识

namespace bustub {

BufferPoolManagerInstance::BufferPoolManagerInstance(size_t pool_size, DiskManager *disk_manager, size_t replacer_k,
                                                     LogManager *log_manager)
    : pool_size_(pool_size), disk_manager_(disk_manager), log_manager_(log_manager) {
  std::lock_guard latch(latch_);
  // we allocate a consecutive memory space for the buffer pool
  pages_ = new Page[pool_size_];
  page_table_ = new ExtendibleHashTable<page_id_t, frame_id_t>(bucket_size_);
  replacer_ = new LRUKReplacer(pool_size, replacer_k);

  // Initially, every page is in the free list.
  for (size_t i = 0; i < pool_size_; ++i) {
    free_list_.emplace_back(static_cast<int>(i));
  }
}

BufferPoolManagerInstance::~BufferPoolManagerInstance() {
  delete[] pages_;
  delete page_table_;
  delete replacer_;
}

auto BufferPoolManagerInstance::NewPgImp(page_id_t *page_id) -> Page * {
  // 为新页面寻找一个可用的帧
  frame_id_t frame_id{};
  std::lock_guard latch(latch_);
  if (!free_list_.empty()) {  // 通过空闲列表获取帧
    frame_id = free_list_.front();
    free_list_.pop_front();
  } else if (replacer_->Evict(&frame_id)) {  // 通过驱逐页面获取帧
    // 使用帧id索引到页数组的相应位置获取页，丢弃先前的页
    page_id_t prev_pgid = pages_[frame_id].page_id_;
    if (pages_[frame_id].is_dirty_) {  // 写回脏页
      write_back(pages_ + frame_id);
    }
    page_table_->Remove(prev_pgid);  // 删除先前页到帧的映射关系
  } else {                           // 无可用槽位且无可驱逐页面
    return nullptr;
  }
  *page_id = AllocatePage();  // 分配新页id
  pages_[frame_id].page_id_ = *page_id;
  pages_[frame_id].pin_count_ = 1;  // "钉"住页
  pages_[frame_id].ResetMemory();   // 刷新页内容
  // 对于页表和替换器的操作本来就是线程安全的
  page_table_->Insert(*page_id, frame_id);  // 添加页与帧的映射
  replacer_->RecordAccess(frame_id);        // 添加访问记录
  replacer_->SetEvictable(frame_id, false);
  return pages_ + frame_id;
}

auto BufferPoolManagerInstance::FetchPgImp(page_id_t page_id) -> Page * {
  frame_id_t frame_id{};
  std::lock_guard latch(latch_);
  // 目标不在缓存中，需要重新寻找替代页
  if (!page_table_->Find(page_id, frame_id)) {
    if (!free_list_.empty()) {  // 空闲链表有未使用帧
      frame_id = free_list_.front();
      free_list_.pop_front();
    } else if (replacer_->Evict(&frame_id)) {  // 成功驱逐页
      page_id_t prev_pgid = pages_[frame_id].page_id_;
      if (pages_[frame_id].is_dirty_) {  // 丢弃当前帧对应的页
        write_back(pages_ + frame_id);   // 写回脏页
      }
      page_table_->Remove(prev_pgid);  // 删除先前页到帧的映射
    } else {                           // 无可用页
      return nullptr;
    }
    // 从磁盘中读入页面内容，其余步骤同NewPgImp
    disk_manager_->ReadPage(page_id, pages_[frame_id].GetData());
    pages_[frame_id].page_id_ = page_id;
    pages_[frame_id].pin_count_ = 0;  // 更新引用计数
    page_table_->Insert(page_id, frame_id);
  }
  // 添加访问记录并钉住页面
  pages_[frame_id].pin_count_++;  // 每次获取页时都需要累加引用计数
  replacer_->RecordAccess(frame_id);
  replacer_->SetEvictable(frame_id, false);
  return pages_ + frame_id;
}

auto BufferPoolManagerInstance::UnpinPgImp(page_id_t page_id, bool is_dirty) -> bool {
  frame_id_t frame_id{};
  std::lock_guard latch(latch_);
  if (page_id_invalid(page_id, frame_id)) {  // 页面不存在
    return false;
  }
  if (pages_[frame_id].pin_count_ == 0) {  // 页面引用计数已经为0
    return false;
  }
  if (is_dirty) {  // 当is_dirty为true时，设置当前页面的脏位为true
    pages_[frame_id].is_dirty_ = true;
  }
  if (--pages_[frame_id].pin_count_ == 0) {  // 减少引用计数，降为0时更改其状态为为可驱逐
    replacer_->SetEvictable(frame_id, true);
  }
  return true;
}

auto BufferPoolManagerInstance::FlushPgImp(page_id_t page_id) -> bool {
  frame_id_t frame_id{};
  if (page_id_invalid(page_id, frame_id)) {
    return false;
  }
  // 直接写回，而不管页面是否被钉住以及脏标识
  write_back(pages_ + frame_id);
  return true;
}

void BufferPoolManagerInstance::FlushAllPgsImp() {
  for (size_t i = 0; i < pool_size_; ++i) {
    if (pages_[i].page_id_ != INVALID_PAGE_ID) {  // 写回所有有效页面
      write_back(pages_ + i);
    }
  }
}

auto BufferPoolManagerInstance::DeletePgImp(page_id_t page_id) -> bool {
  frame_id_t frame_id{};
  std::lock_guard latch(latch_);
  if (page_id_invalid(page_id, frame_id)) {  // 页面不存在
    return true;
  }
  if (pages_[frame_id].pin_count_ > 0) {  // 已经被钉住
    return false;
  }
  // 删除其所有映射关系
  free_list_.push_front(frame_id);              // 回收空闲帧
  pages_[frame_id].ResetMemory();               // 清空页内容
  pages_[frame_id].page_id_ = INVALID_PAGE_ID;  // 重置页id
  pages_[frame_id].is_dirty_ = false;           // 重置脏标记
  page_table_->Remove(page_id);                 // 移除页与帧的映射关系
  replacer_->Remove(frame_id);                  // 从替换器中移除该帧
  DeallocatePage(page_id);
  return true;
}

auto BufferPoolManagerInstance::AllocatePage() -> page_id_t { return next_page_id_++; }

}  // namespace bustub
