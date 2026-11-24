//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// nested_index_join_executor.cpp
//
// Identification: src/execution/nested_index_join_executor.cpp
//
// Copyright (c) 2015-19, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/nested_index_join_executor.h"
#include "../include/type/value_factory.h"

namespace bustub {

NestIndexJoinExecutor::NestIndexJoinExecutor(ExecutorContext *exec_ctx, const NestedIndexJoinPlanNode *plan,
                                             std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {
  if (!(plan->GetJoinType() == JoinType::LEFT || plan->GetJoinType() == JoinType::INNER)) {
    // Note for 2022 Fall: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

void NestIndexJoinExecutor::Init() {
  child_executor_->Init();

  auto *index_info = exec_ctx_->GetCatalog()->GetIndex(plan_->GetIndexOid());
  auto *tree = dynamic_cast<BPlusTreeIndexForOneIntegerColumn *>(index_info->index_.get());
  auto &key_predicate = plan_->KeyPredicate();
  auto *table_heap = exec_ctx_->GetCatalog()->GetTable(plan_->GetInnerTableOid())->table_.get();

  Tuple outer_tuple{};
  Tuple inner_tuple{};
  RID rid{};
  size_t ousz = child_executor_->GetOutputSchema().GetColumnCount();
  size_t insz = plan_->InnerTableSchema().GetColumnCount();
  std::vector<RID> rids;
  std::vector<Value> join_key;
  std::vector<Value> values(ousz + insz);

  // 取出外层表的所有元组，生成结果并插入到结果集中
  while (child_executor_->Next(&outer_tuple, &rid)) {
    // 生成连接键
    join_key.assign(1, key_predicate->Evaluate(&outer_tuple, child_executor_->GetOutputSchema()));
    rids.clear();
    // 利用索引查找内层表的目标元组（注意此时创建探测元组时使用的schema必须从index_获取）
    tree->ScanKey({join_key, index_info->index_->GetKeySchema()}, &rids, exec_ctx_->GetTransaction());
    // 未找到对应元组，判定是否为左连接，若是则生成空值元组
    if (rids.empty()) {
      if (plan_->GetJoinType() == JoinType::LEFT) {
        puts("left join");
        for (size_t i = 0; i < ousz; i++) {
          values[i] = outer_tuple.GetValue(&child_executor_->GetOutputSchema(), i);
        }
        for (size_t i = ousz; i < ousz + insz; i++) {
          values[i] = ValueFactory::GetNullValueByType(plan_->InnerTableSchema().GetColumn(i - ousz).GetType());
        }
        result_set_.emplace_back(values, &GetOutputSchema());
      }
      continue;
    }
    // 连接元组加入到结果集
    table_heap->GetTuple(rids[0], &inner_tuple, exec_ctx_->GetTransaction());
    for (size_t i = 0; i < ousz; i++) {
      values[i] = outer_tuple.GetValue(&child_executor_->GetOutputSchema(), i);
    }
    for (size_t i = ousz; i < ousz + insz; i++) {
      values[i] = inner_tuple.GetValue(&plan_->InnerTableSchema(), i - ousz);
    }
    result_set_.emplace_back(values, &GetOutputSchema());
  }
}

auto NestIndexJoinExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (cursor_ == result_set_.size()) {
    return false;
  }
  *tuple = result_set_[cursor_++];  // 逐个返回结果集中的元组
  return true;
}

}  // namespace bustub
