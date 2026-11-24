#include "../include/execution/plans/limit_plan.h"
#include "../include/execution/plans/sort_plan.h"
#include "../include/execution/plans/topn_plan.h"
#include "optimizer/optimizer.h"

namespace bustub {

auto Optimizer::OptimizeSortLimitAsTopN(const AbstractPlanNodeRef &plan) -> AbstractPlanNodeRef {
  // TODO(student): implement sort + limit -> top N optimizer rule
  std::vector<AbstractPlanNodeRef> children;
  // 取出所有查询计划的子结点
  for (const auto &child : plan->GetChildren()) {
    children.emplace_back(OptimizeSortLimitAsTopN(child));
  }
  auto optimized_plan = plan->CloneWithChildren(std::move(children));
  // 检查父子结点是否满足要求以确定优化方案
  if (optimized_plan->GetType() == PlanType::Limit) {
    // 当前节点查询计划为Limit，转换为对应类型的计划结点
    const auto &limit_plan = dynamic_cast<const LimitPlanNode &>(*optimized_plan);
    // Limit计划的子节点只能有一个孩子（即order by）
    BUSTUB_ENSURE(limit_plan.GetChildren().size() == 1, "Limit Plan should have exactly 1 child.");
    // 父结点为Limit，子结点为Sort时，转换为TopN计划
    if (limit_plan.GetChildAt(0)->GetType() == PlanType::Sort) {
      const auto &sort_plan = dynamic_cast<const SortPlanNode &>(*limit_plan.GetChildAt(0));
      BUSTUB_ENSURE(sort_plan.GetChildren().size() == 1, "Sort Plan should have exactly 1 order by clause.");
      // 生成TopN计划结点并返回
      return std::make_shared<TopNPlanNode>(limit_plan.output_schema_, sort_plan.GetChildAt(0), sort_plan.GetOrderBy(),
                                            limit_plan.GetLimit());
    }
  }
  return optimized_plan;
}

}  // namespace bustub
