#include "execution/executors/topn_executor.h"

namespace bustub {

TopNExecutor::TopNExecutor(ExecutorContext *exec_ctx, const TopNPlanNode *plan,
                           std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      child_executor_(std::move(child_executor)),
      heap_(cmp_tuple_),
      n_(plan->GetN()) {}

void TopNExecutor::Init() {
  child_executor_->Init();
  Tuple tuple;
  RID rid;
  // 取出子结点的所有元组存放到堆中
  while (child_executor_->Next(&tuple, &rid)) {
    heap_.push(std::move(tuple));
  }
}

auto TopNExecutor::Next(Tuple *tuple, RID *rid) -> bool {
  if (n_ == 0 || heap_.empty()) {  // 已取出前n个元素/堆已空，结束
    return false;
  }
  *tuple = heap_.top();
  *rid = tuple->GetRid();
  heap_.pop();
  n_--;
  return true;
}

}  // namespace bustub
