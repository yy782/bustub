//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// index_scan_executor.cpp
//
// Identification: src/execution/index_scan_executor.cpp
//
// Copyright (c) 2015-19, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
#include "execution/executors/index_scan_executor.h"
#include "execution/expressions/constant_value_expression.h"

namespace bustub {
IndexScanExecutor::IndexScanExecutor(ExecutorContext *exec_ctx, const IndexScanPlanNode *plan)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      index_info_(exec_ctx->GetCatalog()->GetIndex(plan->GetIndexOid())),
      tree_(dynamic_cast<BPlusTreeIndexForOneIntegerColumn *>(index_info_->index_.get())),
      table_info_(exec_ctx_->GetCatalog()->GetTable(index_info_->table_name_)),
      iter_(tree_->GetBeginIterator()),
      txn_(exec_ctx_->GetTransaction()),
      has_predicate_(plan->filter_predicate_ != nullptr) {}

void IndexScanExecutor::Init() {
  if (has_predicate_) {
    if (txn_->GetIsolationLevel() != IsolationLevel::READ_UNCOMMITTED &&
        txn_->GetIntentionExclusiveTableLockSet()->count(table_info_->oid_) != 0U) {
      // 先对表加IS锁，后续再对每个行加S锁，获取锁失败时抛出异常
      // 注：读未提交不需要共享锁，且若同一事务中前面已经对当前表获取了IX锁，则此时无需加锁
      bool success;
      try {
        success =
            exec_ctx_->GetLockManager()->LockTable(txn_, LockManager::LockMode::INTENTION_SHARED, table_info_->oid_);
      } catch (TransactionAbortException &e) {
        throw ExecutionException("Catched exception when trying to get IS lock on table during seq scan: " +
                                 e.GetInfo());
      }
      if (!success) {
        throw ExecutionException("Failed to get IS lock on table during seq scan");
      }
    }
    const auto *rexpr = dynamic_cast<const ConstantValueExpression *>(plan_->filter_predicate_->GetChildAt(1).get());
    // 找到所有对应的RID放到数组中
    tree_->ScanKey({{rexpr->val_}, index_info_->index_->GetKeySchema()}, &rids_, txn_);
    rid_iter_ = rids_.begin();
  }
}

auto IndexScanExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (has_predicate_) {
    if (rid_iter_ != rids_.end()) {
      *rid = *rid_iter_;  // 获取当前RID
      // 需要锁住元组（行级共享锁）
      if (txn_->GetIsolationLevel() != IsolationLevel::READ_UNCOMMITTED) {
        bool success;
        try {  // 加行级共享锁
          success = exec_ctx_->GetLockManager()->LockRow(txn_, LockManager::LockMode::SHARED, table_info_->oid_, *rid);
        } catch (TransactionAbortException &e) {
          throw ExecutionException("Catched exception when trying to get S lock on row during seq scan: " +
                                   e.GetInfo());
        }
        if (!success) {
          throw ExecutionException("Failed to get S lock on row during seq scan");
        }
      }
      auto res = table_info_->table_->GetTuple(*rid, tuple, txn_);
      rid_iter_++;  // 迭代器遍历RID数组
      return res;
    }
    if (txn_->GetIsolationLevel() == IsolationLevel::READ_COMMITTED) {
      // 读已提交需要提前释放（共享）锁，注意先释放行后释放表
      for (auto rid : rids_) {
        exec_ctx_->GetLockManager()->UnlockRow(txn_, table_info_->oid_, rid);
      }
      exec_ctx_->GetLockManager()->UnlockTable(txn_, table_info_->oid_);
    }
    return false;
  }
  if (iter_ == tree_->GetEndIterator()) {
    return false;
  }
  *rid = (*iter_).second;  // 获取RID
  table_info_->table_->GetTuple(*rid, tuple, txn_);
  ++iter_;  // 迭代器遍历树索引
  return true;
}

}  // namespace bustub
