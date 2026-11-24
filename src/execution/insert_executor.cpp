//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// insert_executor.cpp
//
// Identification: src/execution/insert_executor.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <memory>

#include "execution/executors/insert_executor.h"

namespace bustub {

InsertExecutor::InsertExecutor(ExecutorContext *exec_ctx, const InsertPlanNode *plan,
                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {}

void InsertExecutor::Init() {
  child_executor_->Init();
  // 先对表获取IX锁，在对新插入的行获取X锁
  bool success;
  try {
    success = exec_ctx_->GetLockManager()->LockTable(exec_ctx_->GetTransaction(),
                                                     LockManager::LockMode::INTENTION_EXCLUSIVE, plan_->TableOid());
  } catch (TransactionAbortException &e) {
    throw ExecutionException("Catched exception when trying to get IX lock on table during insert: " + e.GetInfo());
  }
  if (!success) {
    throw ExecutionException("Failed to get IX lock on table during insert");
  }
}

auto InsertExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (finished_) {
    return false;
  }

  int count = 0;                            // 插入计数
  auto *txn = exec_ctx_->GetTransaction();  // 获取事务
  auto *catalog = exec_ctx_->GetCatalog();  // 获取元数据
  // 获取表对应的所有索引
  auto indexes = catalog->GetTableIndexes(catalog->GetTable(plan_->TableOid())->name_);
  // 获取表信息
  auto table_info = catalog->GetTable(plan_->TableOid());
  Tuple ne_tup{};
  RID ne_rid{};
  // 一次性将所有元组插入到表中
  while (child_executor_->Next(&ne_tup, rid)) {
    ne_rid = ne_tup.GetRid();  // ValueExector不会操作rid变量，因此需要自行提取rid
    // 插入到表中
    table_info->table_->InsertTuple(ne_tup, &ne_rid, txn);
    // 对新插入的行获取X锁（先插入再获取锁）
    bool success;
    try {
      success = exec_ctx_->GetLockManager()->LockRow(txn, LockManager::LockMode::EXCLUSIVE, plan_->TableOid(), ne_rid);
    } catch (TransactionAbortException &e) {
      throw ExecutionException("Catched exception when trying to get X lock on row during insert: " + e.GetInfo());
    }
    if (!success) {
      throw ExecutionException("Failed to get X lock on row during insert");
    }
    // 遍历所有索引，插入对应的元组
    for (auto index_info : indexes) {
      auto *index = index_info->index_.get();
      // 生成新的key
      auto key = ne_tup.KeyFromTuple(table_info->schema_, *index->GetKeySchema(), index->GetKeyAttrs());
      // 插入到索引
      index->InsertEntry(key, ne_rid, txn);
      // 记录索引写操作
      txn->GetIndexWriteSet()->emplace_back(ne_rid, plan_->TableOid(), WType::INSERT, ne_tup, index_info->index_oid_,
                                            catalog);
    }
    count++;
  }
  // 注：此时不需要释放获取的锁，事务提交或回滚时会统一释放所有锁（strictly 2PL）
  finished_ = true;                                                                  // 标记插入已完成
  *tuple = Tuple(std::vector<Value>{{TypeId::INTEGER, count}}, &GetOutputSchema());  // 插入计数作为输出参数
  return true;
}

}  // namespace bustub
