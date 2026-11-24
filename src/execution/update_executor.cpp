//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// update_executor.cpp
//
// Identification: src/execution/update_executor.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
#include <memory>

#include "execution/executors/update_executor.h"

namespace bustub {

UpdateExecutor::UpdateExecutor(ExecutorContext *exec_ctx, const UpdatePlanNode *plan,
                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      table_info_(exec_ctx_->GetCatalog()->GetTable(plan_->TableOid())),
      child_executor_(std::move(child_executor)) {
  // As of Fall 2022, you DON'T need to implement update executor to have perfect score in project 3 / project 4.
}

void UpdateExecutor::Init() {
  child_executor_->Init();
  bool success;
  try {
    success = exec_ctx_->GetLockManager()->LockTable(exec_ctx_->GetTransaction(),
                                                     LockManager::LockMode::INTENTION_EXCLUSIVE, plan_->TableOid());
  } catch (TransactionAbortException &e) {
    throw ExecutionException("Catched exception when trying to get IX lock on table during update: " + e.GetInfo());
  }
  if (!success) {
    throw ExecutionException("Failed to get IX lock on table during update");
  }
}

auto UpdateExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (finished_) {
    return false;
  }

  Tuple old_tup{};
  Tuple new_tup{};
  int count = 0;
  std::vector<Value> values;
  // 一次性更新好所有待更新元组
  while (child_executor_->Next(&old_tup, rid)) {
    values.clear();
    for (auto &update_expr : plan_->target_expressions_) {
      values.emplace_back(update_expr->Evaluate(&old_tup, child_executor_->GetOutputSchema()));
    }
    bool success;
    try {  // 加行级互斥锁
      success = exec_ctx_->GetLockManager()->LockRow(exec_ctx_->GetTransaction(), LockManager::LockMode::EXCLUSIVE,
                                                     plan_->TableOid(), *rid);
    } catch (TransactionAbortException &e) {
      throw ExecutionException("Catched exception when trying to get X lock on row during update: " + e.GetInfo());
    }
    if (!success) {
      throw ExecutionException("Failed to get X lock on row during update");
    }
    new_tup = Tuple(values, &child_executor_->GetOutputSchema());
    table_info_->table_->UpdateTuple(
        new_tup, *rid, exec_ctx_->GetTransaction());  // 更新表中对应元组（注意此处一定是先锁住元组再更新）
    // 注：由于使用的是非聚簇索引，因此此处不需要更新索引
    count++;
  }

  finished_ = true;
  *tuple = Tuple(std::vector<Value>{{TypeId::INTEGER, count}}, &GetOutputSchema());
  return true;
}

}  // namespace bustub
