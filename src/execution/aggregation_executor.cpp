//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// aggregation_executor.cpp
//
// Identification: src/execution/aggregation_executor.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
#include <memory>
#include <vector>

#include "execution/executors/aggregation_executor.h"

namespace bustub {

AggregationExecutor::AggregationExecutor(ExecutorContext *exec_ctx, const AggregationPlanNode *plan,
                                         std::unique_ptr<AbstractExecutor> &&child)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      child_(std::move(child)),
      aht_(plan->aggregates_, plan->agg_types_),
      aht_iterator_(aht_.Begin()),
      gbsz_(plan_->GetGroupBys().size()),
      agsz_(plan_->GetAggregates().size()),
      tval_(gbsz_ + agsz_) {}

void AggregationExecutor::Init() {
  //* 由于Aggregation是流水线中断器，会打破iterato model的规则，
  //* 因此直接在Init内完成所有的聚合操作保存到哈希表中，随后在Next函数中用迭代器逐条返回即可
  child_->Init();
  Tuple tuple{};
  RID rid{};
  // 遍历子计划的所有元组，计算聚合并存储到哈希表中
  while (child_->Next(&tuple, &rid)) {
    aht_.InsertCombine(MakeAggregateKey(&tuple), MakeAggregateValue(&tuple));
  }
  aht_iterator_ = aht_.Begin();  // 重置迭代器
}

auto AggregationExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (aht_iterator_ == aht_.End()) {               // 已经到达末尾或表为空
    if (!done_ && plan_->GetGroupBys().empty()) {  // 空表且不存在group值，构造默认元组
      *tuple = {aht_.GenerateInitialAggregateValue().aggregates_, &GetOutputSchema()};
      done_ = true;
      return true;
    }
    return false;  // 结束
  }
  // 用聚合好的值构造元组
  for (size_t i = 0; i < gbsz_; i++) {
    tval_[i] = aht_iterator_.Key().group_bys_[i];
  }
  for (size_t i = gbsz_; i < gbsz_ + agsz_; i++) {
    tval_[i] = aht_iterator_.Val().aggregates_[i - gbsz_];
  }
  *tuple = {tval_, &GetOutputSchema()};
  *rid = tuple->GetRid();
  ++aht_iterator_;
  done_ = true;
  return true;
}

auto AggregationExecutor::GetChildExecutor() const -> const AbstractExecutor * { return child_.get(); }

}  // namespace bustub
