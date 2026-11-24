//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// lru_k_replacer.cpp
//
// Identification: src/buffer/lru_k_replacer.cpp
//
// Copyright (c) 2015-2022, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "buffer/lru_k_replacer.h"

namespace bustub {

LRUKReplacer::LRUKReplacer(size_t num_frames, size_t k) : replacer_size_(num_frames), k_(k) {
  entries_.resize(replacer_size_, {});  // 初始化所有条目
}

auto LRUKReplacer::Evict(frame_id_t *frame_id) -> bool {
  // 选择倒数第k次访问时间最久的可驱逐条目执行驱逐，若所有条目访问都未超过k次，按LRU驱逐
  std::lock_guard lock(latch_);
  if (evict_queue_.empty()) {  // 无可用条目
    return false;
  }
  // 排序策略保证头部元素一定是下一次被驱逐的条目
  auto victim = evict_queue_.begin();
  *frame_id = victim->second;
  evict_queue_.erase(victim->first);  // 移除条目
  entries_[*frame_id] = {};           // 清空条目相关信息
  return true;
}

void LRUKReplacer::RecordAccess(frame_id_t frame_id) {
  BUSTUB_ASSERT((size_t)frame_id < replacer_size_, "frame_id out of bound.");  // 检查帧id不合法的情况
  std::lock_guard lock(latch_);
  // flag表示添加新纪录前的大小状态
  int8_t flag = entries_[frame_id].records_.size() == k_ ? 1 : 0;
  auto prev_ts = entries_[frame_id].records_.empty() ? -1 : entries_[frame_id].records_.front();
  if (flag == 1) {  // 大小已经达到k，需要移除过期记录
    entries_[frame_id].records_.pop();
  }
  // 当前状态为可驱逐且添加新记录后大小会大于等于k时，更新维护的时间戳
  if (entries_[frame_id].state_ && entries_[frame_id].records_.size() >= k_ - 1) {
    evict_queue_.erase({flag, prev_ts});
    evict_queue_[{1, entries_[frame_id].records_.front()}] = frame_id;
  }
  entries_[frame_id].records_.push(++current_timestamp_);  // 累加时间戳
}

void LRUKReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {
  BUSTUB_ASSERT((size_t)frame_id < replacer_size_, "frame_id out of bound.");
  std::lock_guard lock(latch_);
  if (entries_[frame_id].records_.empty()) {  // 帧条目不存在
    return;
  }
  bool prev = entries_[frame_id].state_;
  bool now = entries_[frame_id].state_ = set_evictable;
  // 根据情况适时调整大小以及增减驱逐队列的条目
  int8_t sz = entries_[frame_id].records_.size() == k_ ? 1 : 0;
  if (now && !prev) {  // 不可驱逐->可驱逐
    evict_queue_[{sz, entries_[frame_id].records_.front()}] = frame_id;
  } else if (!now && prev) {  // 可驱逐->不可驱逐
    evict_queue_.erase({sz, entries_[frame_id].records_.front()});
  }
}

void LRUKReplacer::Remove(frame_id_t frame_id) {
  std::lock_guard lock(latch_);
  if (!entries_[frame_id].state_) {  // 只处理可驱逐的条目
    return;
  }
  // 清空条目相关信息
  evict_queue_.erase({entries_[frame_id].records_.size() == k_ ? 1 : 0, entries_[frame_id].records_.front()});
  entries_[frame_id] = {};
}

auto LRUKReplacer::Size() -> size_t {
  std::lock_guard lock(latch_);
  return evict_queue_.size();
}

}  // namespace bustub
