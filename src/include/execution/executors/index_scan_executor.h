//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// index_scan_executor.h
//
// Identification: src/include/execution/executors/index_scan_executor.h
//
// Copyright (c) 2015-20, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <vector>

#include "common/rid.h"
#include "execution/executor_context.h"
#include "execution/executors/abstract_executor.h"
#include "execution/plans/index_scan_plan.h"
#include "storage/table/tuple.h"

namespace bustub {

/**
 * IndexScanExecutor executes an index scan over a table.
 */

class IndexScanExecutor : public AbstractExecutor {
 public:
  /**
   * Creates a new index scan executor.
   * @param exec_ctx the executor context
   * @param plan the index scan plan to be executed
   */
  IndexScanExecutor(ExecutorContext *exec_ctx, const IndexScanPlanNode *plan);

  auto GetOutputSchema() const -> const Schema & override { return plan_->OutputSchema(); }

  void Init() override;

  auto Next(Tuple *tuple, RID *rid) -> bool override;

 private:
  /** The index scan plan node to be executed. */
  const IndexScanPlanNode *plan_;
  IndexInfo *index_info_;  // 给定计划的索引信息
  BPlusTreeIndexForOneIntegerColumn *tree_;
  TableInfo *table_info_;                           // 表相关信息
  BPlusTreeIndexIteratorForOneIntegerColumn iter_;  // 索引迭代器
  Transaction *txn_;
  bool has_predicate_;                   // 是否有谓词
  std::vector<RID> rids_;                // 存放符合条件的rid（仅在有谓词时使用，下同）
  std::vector<RID>::iterator rid_iter_;  // 遍历RID的迭代器
};
}  // namespace bustub
