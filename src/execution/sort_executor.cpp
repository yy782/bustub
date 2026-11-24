#include "execution/executors/sort_executor.h"

namespace bustub {

SortExecutor::SortExecutor(ExecutorContext *exec_ctx, const SortPlanNode *plan,
                           std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {}

void SortExecutor::Init() {
  child_executor_->Init();
  // 将所有元素排好序后放入结果集中
  auto order_by = plan_->GetOrderBy();
  auto schema = child_executor_->GetOutputSchema();
  Tuple tuple;
  RID rid;
  while (child_executor_->Next(&tuple, &rid)) {
    result_set_.emplace_back(tuple);
  }
  std::sort(result_set_.begin(), result_set_.end(), [&](const Tuple &a, const Tuple &b) {
    for (auto &[order_type, expr] : order_by) {
      // 过滤出用于比较的值
      auto va = expr->Evaluate(&a, schema);
      auto vb = expr->Evaluate(&b, schema);
      if (va.CompareEquals(vb) == CmpBool::CmpTrue) {  // 相等时比较下一对值
        continue;
      }
      switch (order_type) {
        case OrderByType::DESC:
          return va.CompareGreaterThan(vb) == CmpBool::CmpTrue;
        default:  // 默认升序排序
          return va.CompareLessThan(vb) == CmpBool::CmpTrue;
      }
    }
    return true;  // 所有比较均相等时返回true
  });
}

auto SortExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (cursor_ == result_set_.size()) {
    return false;
  }
  *tuple = result_set_[cursor_++];
  *rid = tuple->GetRid();
  return true;
}

}  // namespace bustub
