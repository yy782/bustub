//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// seq_scan_executor.cpp
//
// Identification: src/execution/seq_scan_executor.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/seq_scan_executor.h"

namespace bustub {

SeqScanExecutor::SeqScanExecutor(ExecutorContext *exec_ctx, const SeqScanPlanNode *plan)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      table_heap_(exec_ctx_->GetCatalog()->GetTable(plan_->GetTableOid())->table_.get()),
      itr_(table_heap_->Begin(exec_ctx_->GetTransaction())),
      txn_(exec_ctx->GetTransaction()),
      has_predicate_(plan->filter_predicate_ != nullptr) {}

void SeqScanExecutor::Init() {
  if (txn_->GetIsolationLevel() != IsolationLevel::READ_UNCOMMITTED &&
      txn_->GetIntentionExclusiveTableLockSet()->count(plan_->GetTableOid()) == 0) {
    // 先对表加IS锁，后续再对每个行加S锁，获取锁失败时抛出异常
    // 注：读未提交不需要共享锁，且若同一事务中前面已经对当前表获取了IX锁，则此时无需加锁
    bool success;
    try {
      success =
          exec_ctx_->GetLockManager()->LockTable(txn_, LockManager::LockMode::INTENTION_SHARED, plan_->GetTableOid());
    } catch (TransactionAbortException &e) {
      throw ExecutionException("Catched exception when trying to get IS lock on table during seq scan: " + e.GetInfo());
    }
    if (!success) {
      throw ExecutionException("Failed to get IS lock on table during seq scan");
    }
  }
}

auto SeqScanExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  do {  // 持续扫描直至扫描到最后一个元组或存在谓词且当前元组满足谓词条件
    if (itr_ == table_heap_->End()) {  // 扫描到了最后一个元组，结束
      if (txn_->GetIsolationLevel() == IsolationLevel::READ_COMMITTED) {
        // 读已提交需要提前释放（共享）锁，注意先释放行后释放表
        for (auto rid : locked_row_) {
          exec_ctx_->GetLockManager()->UnlockRow(txn_, plan_->GetTableOid(), rid);
        }
        exec_ctx_->GetLockManager()->UnlockTable(txn_, plan_->GetTableOid());
      }
      return false;
    }
    *tuple = *itr_++;
    // 有谓词时，先判断当前元组是否符合条件，只锁住并返回符合条件的元组
    // 注：当前结点的父结点为filter时，父结点会将其自身的谓词合并到当前结点，也只有此种情况下当前结点会拥有谓词，并且最多只能合并一个谓词
  } while (has_predicate_ && !plan_->filter_predicate_->Evaluate(tuple, GetOutputSchema()).GetAs<bool>());
  *rid = tuple->GetRid();

  if (txn_->GetIsolationLevel() != IsolationLevel::READ_UNCOMMITTED) {
    bool success;
    try {  // 加行级共享锁
      success = exec_ctx_->GetLockManager()->LockRow(txn_, LockManager::LockMode::SHARED, plan_->GetTableOid(), *rid);
    } catch (TransactionAbortException &e) {
      throw ExecutionException("Catched exception when trying to get S lock on row during seq scan: " + e.GetInfo());
    }
    if (!success) {
      throw ExecutionException("Failed to get S lock on row during seq scan");
    }
    locked_row_.push_back(*rid);
  }

  return true;
}

}  // namespace bustub
