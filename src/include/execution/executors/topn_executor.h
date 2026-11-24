//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// topn_executor.h
//
// Identification: src/include/execution/executors/topn_executor.h
//
// Copyright (c) 2015-2022, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <memory>
#include <queue>
#include <vector>

#include "execution/executor_context.h"
#include "execution/executors/abstract_executor.h"
#include "execution/plans/seq_scan_plan.h"
#include "execution/plans/topn_plan.h"
#include "storage/table/tuple.h"

namespace bustub {

/**
 * The TopNExecutor executor executes a topn.
 */
class TopNExecutor : public AbstractExecutor {
 public:
  /**
   * Construct a new TopNExecutor instance.
   * @param exec_ctx The executor context
   * @param plan The topn plan to be executed
   */
  TopNExecutor(ExecutorContext *exec_ctx, const TopNPlanNode *plan, std::unique_ptr<AbstractExecutor> &&child_executor);

  /** Initialize the topn */
  void Init() override;

  /**
   * Yield the next tuple from the topn.
   * @param[out] tuple The next tuple produced by the topn
   * @param[out] rid The next tuple RID produced by the topn
   * @return `true` if a tuple was produced, `false` if there are no more tuples
   */
  auto Next(Tuple *tuple, RID *rid) -> bool override;

  /** @return The output schema for the topn */
  auto GetOutputSchema() const -> const Schema & override { return plan_->OutputSchema(); }

 private:
  /* 用于在堆中比较元组的函数对象 */
  std::function<bool(const Tuple &, const Tuple &)> cmp_tuple_ = [&](const Tuple &a, const Tuple &b) -> bool {
    auto &order_by = plan_->GetOrderBy();
    auto &schema = child_executor_->GetOutputSchema();
    for (const auto &[order_type, expr] : order_by) {
      // 过滤出用于比较的值
      auto va = expr->Evaluate(&a, schema);
      auto vb = expr->Evaluate(&b, schema);
      if (va.CompareEquals(vb) == CmpBool::CmpTrue) {  // 相等时比较下一对值
        continue;
      }
      switch (order_type) {
        case OrderByType::DESC:  // 降序
          return va.CompareLessThan(vb) == CmpBool::CmpTrue;
        default:  // 默认升序（小根堆）
          return va.CompareGreaterThan(vb) == CmpBool::CmpTrue;
      }
    }
    return true;  // 所有比较均相等时返回true
  };
  /** The topn plan node to be executed */
  const TopNPlanNode *plan_;
  /** The child executor that produces tuples for the topn */
  std::unique_ptr<AbstractExecutor> child_executor_;
  /** 维护所有元素的堆，在输出结果时只弹出前N个元素 */
  std::priority_queue<Tuple, std::vector<Tuple>, decltype(cmp_tuple_)> heap_;
  size_t n_;
};
}  // namespace bustub
