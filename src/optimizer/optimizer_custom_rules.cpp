#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/plans/abstract_plan.h"
#include "execution/plans/filter_plan.h"
#include "execution/plans/index_scan_plan.h"
#include "execution/plans/seq_scan_plan.h"
#include "optimizer/optimizer.h"

// Note for 2022 Fall: You can add all optimizer rule implementations and apply the rules as you want in this file. Note
// that for some test cases, we force using starter rules, so that the configuration here won't take effects. Starter
// rule can be forcibly enabled by `set force_optimizer_starter_rule=yes`.

namespace bustub {

auto Optimizer::OptimizeCustom(const AbstractPlanNodeRef &plan) -> AbstractPlanNodeRef {
  auto p = plan;
  p = OptimizeMergeProjection(p);
  p = OptimizeMergeFilterNLJ(p);
  p = OptimizeMergeFilterIndexScan(p);
  p = OptimizeMergeFilterScan(p);
  p = OptimizeNLJAsIndexJoin(p);
  p = OptimizeNLJAsHashJoin(p);  // Enable this rule after you have implemented hash join.
  p = OptimizeOrderByAsIndexScan(p);
  p = OptimizeSortLimitAsTopN(p);
  return p;
}

auto Optimizer::OptimizeMergeFilterIndexScan(const AbstractPlanNodeRef &plan) -> AbstractPlanNodeRef {
  //* 思路：若父节点为Filter子结点为SeqScan，Filter的谓词为 colval = constval 的形式，且colval上建有索引，
  //* 则将两节点合并为一个IndexScan并将Filter的谓词传入到IndexScanPlan中，使其可以直接使用索引的GetValue()快速查找值
  std::vector<AbstractPlanNodeRef> children;
  // 后序遍历，自底向上处理
  for (const auto &child : plan->GetChildren()) {
    children.emplace_back(OptimizeMergeFilterIndexScan(child));
  }
  // 此时子结点都已优化完毕，开始处理本节点
  auto optimized_plan = plan->CloneWithChildren(std::move(children));

  if (optimized_plan->GetType() == PlanType::Filter) {
    const auto &filter_plan = dynamic_cast<const FilterPlanNode &>(*optimized_plan);
    BUSTUB_ASSERT(filter_plan.children_.size() == 1, "must have exactly one children");
    const auto &child_plan = *filter_plan.children_[0];
    if (child_plan.GetType() == PlanType::SeqScan) {  // 子结点必须是SeqScan操作
      const auto &seq_scan_plan = dynamic_cast<const SeqScanPlanNode &>(child_plan);
      const auto *table_info = catalog_.GetTable(seq_scan_plan.table_name_);
      const auto indices = catalog_.GetTableIndexes(table_info->name_);
      // 检查filter的谓词表达式和元素
      if (const auto *expr = dynamic_cast<const ComparisonExpression *>(filter_plan.predicate_.get());
          expr != nullptr) {                              // 谓词表达式必须是比较表达式
        if (expr->comp_type_ == ComparisonType::Equal) {  // 等式比较
          if (const auto *lexpr = dynamic_cast<const ColumnValueExpression *>(expr->GetChildAt(0).get());
              lexpr != nullptr) {  // 左表达式必须是列值表达式
            if (const auto *rexpr = dynamic_cast<const ConstantValueExpression *>(expr->GetChildren()[1].get());
                rexpr != nullptr) {  // 右表达式必须是常量值表达式
              // 遍历索引，查找是否有匹配的列
              for (const auto *index : indices) {
                const auto &columns = index->key_schema_.GetColumns();
                if (columns.size() == 1 &&
                    columns[0].GetName() == table_info->schema_.GetColumn(lexpr->GetColIdx()).GetName()) {
                  // 匹配成功，构造IndexScanPlan并返回
                  return std::make_shared<IndexScanPlanNode>(optimized_plan->output_schema_, index->index_oid_,
                                                             filter_plan.GetPredicate());
                }
              }
            }
          }
        }
      }
    }
  }

  return optimized_plan;
}

}  // namespace bustub
