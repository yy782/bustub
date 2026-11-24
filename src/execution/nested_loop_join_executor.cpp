//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// nested_loop_join_executor.cpp
//
// Identification: src/execution/nested_loop_join_executor.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/nested_loop_join_executor.h"
#include "../include/type/value_factory.h"
#include "binder/table_ref/bound_join_ref.h"
#include "common/exception.h"

namespace bustub {

NestedLoopJoinExecutor::NestedLoopJoinExecutor(ExecutorContext *exec_ctx, const NestedLoopJoinPlanNode *plan,
                                               std::unique_ptr<AbstractExecutor> &&left_executor,
                                               std::unique_ptr<AbstractExecutor> &&right_executor)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      left_executor_(std::move(left_executor)),
      right_executor_(std::move(right_executor)) {
  if (!(plan->GetJoinType() == JoinType::LEFT || plan->GetJoinType() == JoinType::INNER)) {
    // Note for 2022 Fall: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

void NestedLoopJoinExecutor::Init() {
  left_executor_->Init();
  right_executor_->Init();
  Tuple left_tuple{};
  RID rid{};
  // 取出并暂存右儿子的所有元组
  std::vector<Tuple> right_tuples;
  while (right_executor_->Next(&left_tuple, &rid)) {
    right_tuples.emplace_back(left_tuple);
  }
  // 连接左右元组
  auto &join_predicate = plan_->Predicate();
  auto lsz = left_executor_->GetOutputSchema().GetColumnCount();
  auto rsz = right_executor_->GetOutputSchema().GetColumnCount();
  std::vector<Value> values(lsz + rsz);  // 用于存合并后的元组
  // 取出左儿子的所有元组，对每个左元组遍历所有右元组执行连接匹配
  while (left_executor_->Next(&left_tuple, &rid)) {
    bool matched = false;  // 标识当前左元组是否已经匹配成功
    for (auto &right_tuple : right_tuples) {
      auto res = join_predicate.EvaluateJoin(&left_tuple, left_executor_->GetOutputSchema(), &right_tuple,
                                             right_executor_->GetOutputSchema());
      if (!res.IsNull() && res.GetAs<bool>()) {  // 连接成功，添加结果
        // 合并元组值
        for (size_t i = 0; i < lsz; i++) {
          values[i] = left_tuple.GetValue(&left_executor_->GetOutputSchema(), i);
        }
        for (size_t i = lsz; i < lsz + rsz; i++) {
          values[i] = right_tuple.GetValue(&right_executor_->GetOutputSchema(), i - lsz);
        }
        result_set_.emplace_back(values, &GetOutputSchema());
        matched = true;
      }
    }
    // 未匹配成功但是左连接，需要添加左元组和右元组中相应属性设置为NULL的连接结果
    if (!matched && plan_->GetJoinType() == JoinType::LEFT) {
      for (size_t i = 0; i < lsz; i++) {
        values[i] = left_tuple.GetValue(&left_executor_->GetOutputSchema(), i);
      }
      // 对右元组的所有属性生成NULL值
      for (size_t i = lsz; i < lsz + rsz; i++) {
        values[i] = ValueFactory::GetNullValueByType(right_executor_->GetOutputSchema().GetColumn(i - lsz).GetType());
      }
      result_set_.emplace_back(values, &GetOutputSchema());
    }
  }
}

auto NestedLoopJoinExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (cursor_ == result_set_.size()) {
    return false;
  }
  *tuple = result_set_[cursor_++];
  return true;
}

}  // namespace bustub
