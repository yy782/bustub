//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// hash_join_executor.cpp
//
// Identification: src/execution/hash_join_executor.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/hash_join_executor.h"
#include "../include/common/util/hash_util.h"
#include "../include/type/value_factory.h"

// Note for 2022 Fall: You don't need to implement HashJoinExecutor to pass all tests. You ONLY need to implement it
// if you want to get faster in leaderboard tests.

namespace bustub {

HashJoinExecutor::HashJoinExecutor(ExecutorContext *exec_ctx, const HashJoinPlanNode *plan,
                                   std::unique_ptr<AbstractExecutor> &&left_child,
                                   std::unique_ptr<AbstractExecutor> &&right_child)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      left_child_(std::move(left_child)),
      right_child_(std::move(right_child)) {
  if (!(plan->GetJoinType() == JoinType::LEFT || plan->GetJoinType() == JoinType::INNER)) {
    // Note for 2022 Fall: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

void HashJoinExecutor::Init() {
  left_child_->Init();
  right_child_->Init();
  // 左右表连接键的表达式
  auto &lexpr = plan_->LeftJoinKeyExpression();
  auto &rexpr = plan_->RightJoinKeyExpression();
  Tuple left_tuple;
  Tuple right_tuple;
  RID rid;
  std::unordered_map<hash_t, std::list<Tuple>> hashmap;  // 存储右表元组的哈希表
  while (right_child_->Next(&right_tuple, &rid)) {       // 遍历并取出右表所有元组
    auto val = rexpr.Evaluate(&right_tuple, right_child_->GetOutputSchema());
    // 计算哈希值并加入到对应槽位中
    hashmap[HashUtil::HashValue(&val)].push_front(right_tuple);
  }
  // 遍历左表，查找相应的哈希条目做连接，并生成结果集
  size_t lsz = plan_->GetLeftPlan()->OutputSchema().GetColumnCount();
  size_t rsz = plan_->GetRightPlan()->OutputSchema().GetColumnCount();
  std::vector<Value> tval(lsz + rsz);
  while (left_child_->Next(&left_tuple, &rid)) {  // 取出所有左表元组
    bool joined = false;                          // 标记当前左表元组是否成功连接过右表元组
    auto lval = lexpr.Evaluate(&left_tuple, left_child_->GetOutputSchema());
    auto hash_val = HashUtil::HashValue(&lval);
    auto t = hashmap.find(hash_val);
    if (t != hashmap.end()) {  // 找到匹配槽位
      auto &ls = t->second;
      for (auto &right_tuple : ls) {
        // 由于使用哈希优化的一定是equijoin，因此此处需要判断的是是否相等
        if (lval.CompareEquals(rexpr.Evaluate(&right_tuple, right_child_->GetOutputSchema())) == CmpBool::CmpTrue) {
          // 匹配成功，连接元组并加入到结果集
          for (size_t i = 0; i < lsz; i++) {
            tval[i] = left_tuple.GetValue(&left_child_->GetOutputSchema(), i);
          }
          for (size_t i = lsz; i < lsz + rsz; i++) {
            tval[i] = right_tuple.GetValue(&right_child_->GetOutputSchema(), i - lsz);
          }
          result_set_.emplace_back(tval, &GetOutputSchema());
          joined = true;  // 标识已连接过当前左元组
        }
      }
    }
    // 已连接成功或连接类型不为左连接，跳过进入下一轮循环
    if (joined || !(plan_->GetJoinType() == JoinType::LEFT)) {
      continue;
    }
    // 未成功匹配到右元组且连接类型为左连接，连接左元组的值与右元组对应类型的空值添加到结果集中
    for (size_t i = 0; i < lsz; i++) {
      tval[i] = left_tuple.GetValue(&left_child_->GetOutputSchema(), i);
    }
    for (size_t i = lsz; i < lsz + rsz; i++) {  // 生成空值
      tval[i] = ValueFactory::GetNullValueByType(right_child_->GetOutputSchema().GetColumn(i - lsz).GetType());
    }
    result_set_.emplace_back(tval, &GetOutputSchema());
  }
}

auto HashJoinExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (cursor_ == result_set_.size()) {
    return false;
  }
  *tuple = result_set_[cursor_++];
  return true;
}

}  // namespace bustub
