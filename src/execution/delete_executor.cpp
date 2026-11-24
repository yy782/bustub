//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// delete_executor.cpp
//
// Identification: src/execution/delete_executor.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <memory>

#include "execution/executors/delete_executor.h"

namespace bustub {

DeleteExecutor::DeleteExecutor(ExecutorContext *exec_ctx, const DeletePlanNode *plan,
                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {}

void DeleteExecutor::Init() {
  child_executor_->Init();
  // 先对表获取IX锁，在对新插入的行获取X锁
  bool success;
  try {
    success = exec_ctx_->GetLockManager()->LockTable(exec_ctx_->GetTransaction(),
                                                     LockManager::LockMode::INTENTION_EXCLUSIVE, plan_->TableOid());
  } catch (TransactionAbortException &e) {
    throw ExecutionException("Catched exception when trying to get IX lock on table during delete: " + e.GetInfo());
  }
  if (!success) {
    throw ExecutionException("Failed to get IX lock on table during delete");
  }
}

auto DeleteExecutor::Next([[maybe_unused]] Tuple *tuple, RID *rid) -> bool {
  if (finished_) {
    return false;
  }
  int count = 0;  // 删除计数
  auto *txn = exec_ctx_->GetTransaction();
  auto *catalog = exec_ctx_->GetCatalog();
  // 获取表对应的所有索引
  auto indexes_info = catalog->GetTableIndexes(catalog->GetTable(plan_->TableOid())->name_);
  // 获取表信息
  auto table_info = catalog->GetTable(plan_->TableOid());
  Tuple ne_tup{};
  RID ne_rid{};
  while (child_executor_->Next(&ne_tup, &ne_rid)) {
    // 对待删除的行获取X锁
    bool success;
    try {
      success = exec_ctx_->GetLockManager()->LockRow(txn, LockManager::LockMode::EXCLUSIVE, plan_->TableOid(), ne_rid);
    } catch (TransactionAbortException &e) {
      throw ExecutionException("Catched exception when trying to get X lock on row during delete: " + e.GetInfo());
    }
    if (!success) {
      throw ExecutionException("Failed to get X lock on row during delete");
    }
    // 先标记为删除而不直接删除，待到事务结束时统一处理
    table_info->table_->MarkDelete(ne_rid, txn);
    // 遍历所有索引并删除相应元素
    for (auto index_info : indexes_info) {
      auto *index = index_info->index_.get();
      auto key = ne_tup.KeyFromTuple(table_info->schema_, index_info->key_schema_, index->GetKeyAttrs());
      index->DeleteEntry(key, ne_rid, txn);
      txn->GetIndexWriteSet()->emplace_back(ne_rid, plan_->TableOid(), WType::DELETE, ne_tup, index_info->index_oid_,
                                            catalog);
    }
    count++;
  }
  finished_ = true;
  std::vector<Value> res = {{TypeId::INTEGER, count}};
  *tuple = Tuple(res, &GetOutputSchema());
  return true;
}

}  // namespace bustub
