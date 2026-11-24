//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// lock_manager.cpp
//
// Identification: src/concurrency/lock_manager.cpp
//
// Copyright (c) 2015-2019, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "concurrency/lock_manager.h"

#include "common/config.h"
#include "concurrency/transaction.h"
#include "concurrency/transaction_manager.h"

namespace bustub {
// 初始化相关匹配矩阵
const bool LockManager::COMPATIBLE[][5] = {{true, false, true, false, false},
                                           {false, false, false, false, false},
                                           {true, false, true, true, true},
                                           {false, false, true, true, false},
                                           {false, false, true, false, false}};

const bool LockManager::UPGRADEABLE[][5] = {{false, true, false, false, true},
                                            {false, false, false, false, false},
                                            {true, true, false, true, true},
                                            {false, true, false, false, true},
                                            {false, true, false, false, false}};

const bool LockManager::LEVEL_MATCH[][5] = {{true, true, true, true, true}, {false, true, false, true, true}};

auto LockManager::LockTable(Transaction *txn, LockMode lock_mode, const table_oid_t &oid) -> bool {
  // 读未提交模式下不支持共享锁
  if (txn->GetIsolationLevel() == IsolationLevel::READ_UNCOMMITTED && lock_mode != LockMode::EXCLUSIVE &&
      lock_mode != LockMode::INTENTION_EXCLUSIVE) {
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::LOCK_SHARED_ON_READ_UNCOMMITTED);
  }
  // 事务已进入shrinking阶段，仅在事务隔离级别为READ_COMMITTED且请求共享锁时不抛出异常
  if (txn->GetState() == TransactionState::SHRINKING &&
      !(txn->GetIsolationLevel() == IsolationLevel::READ_COMMITTED &&
        (lock_mode == LockMode::SHARED || lock_mode == LockMode::INTENTION_SHARED))) {
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::LOCK_ON_SHRINKING);
  }
  // 获取目标资源的锁请求队列
  table_lock_map_latch_.lock();
  if (table_lock_map_.count(oid) == 0) {  // 目标资源不存在，创建新的请求队列
    table_lock_map_.emplace(oid, std::make_shared<LockRequestQueue>());
  }
  auto &lrq = table_lock_map_[oid];
  std::unique_lock latch(lrq->latch_);
  table_lock_map_latch_.unlock();
  bool flag;  // 处理升级请求的标识
  try {       // 检查并处理更新请求，可能会抛出异常
    flag = lrq->CheckUpgrade(txn, lock_mode, true);
  } catch (TransactionAbortException &e) {
    throw e;
  }
  if (!flag) {  // 升级前后的锁等级一致，直接返回
    return true;
  }
  // 创建新请求并加入到队列中（锁的获取要遵循FIFO原则）
  auto tlr = std::make_shared<LockRequest>(txn->GetTransactionId(), lock_mode, oid);
  lrq->request_queue_.emplace_back(tlr);
  // 阻塞直到成功获取锁
  while (!lrq->GrantLock(tlr.get())) {
    lrq->cv_.wait(latch);
    // 等待过程中被意外中断（如被检测到死锁），删除事务请求并返回
    if (txn->GetState() == TransactionState::ABORTED) {
      // 由于事务被中断，因此当事务等待升级时需要取消此次升级
      if (lrq->upgrading_ == txn->GetTransactionId()) {
        lrq->upgrading_ = INVALID_TXN_ID;
      }
      lrq->Remove(txn->GetTransactionId());
      return false;
    }
  }
  // 成功获取锁且事务状态正常
  lrq->holders_[txn->GetTransactionId()] = lock_mode;  // 添加持有锁的事务映射
  tlr->granted_ = true;                                // 标记为已获取锁
  if (txn->GetTransactionId() == lrq->upgrading_) {
    lrq->upgrading_ = INVALID_TXN_ID;  // 升级完成，清空升级事务ID
  }
  // 事务的锁队列加入对应的表锁
  UPDATE_TXN_TABLE_LOCK_SET(txn, oid, lock_mode, insert);
  return true;
}

auto LockManager::UnlockTable(Transaction *txn, const table_oid_t &oid) -> bool {
  // 确保当前事务已经不持有该表内的任何行锁
  if (!(*txn->GetSharedRowLockSet())[oid].empty() || !(*txn->GetExclusiveRowLockSet())[oid].empty()) {
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::TABLE_UNLOCKED_BEFORE_UNLOCKING_ROWS);
  }
  // 确保事务持有对该表的锁
  table_lock_map_latch_.lock();
  if (table_lock_map_.count(oid) == 0) {  // 不持有对当前资源的锁，返回异常
    table_lock_map_latch_.unlock();
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::ATTEMPTED_UNLOCK_BUT_NO_LOCK_HELD);
  }
  auto &lrq = table_lock_map_[oid];
  std::lock_guard latch(lrq->latch_);  // 锁住请求队列
  table_lock_map_latch_.unlock();
  auto opt = lrq->HasLock(txn->GetTransactionId());
  if (!opt) {
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::ATTEMPTED_UNLOCK_BUT_NO_LOCK_HELD);
  }
  // 只有解锁S/X锁会改变事务的状态
  if (txn->GetState() != TransactionState::COMMITTED && txn->GetState() != TransactionState::ABORTED &&
      (opt.value() == LockMode::SHARED || opt.value() == LockMode::EXCLUSIVE)) {
    switch (txn->GetIsolationLevel()) {
      case IsolationLevel::REPEATABLE_READ:
        txn->SetState(TransactionState::SHRINKING);
        break;
      case IsolationLevel::READ_COMMITTED:
        if (opt.value() == LockMode::EXCLUSIVE) {
          txn->SetState(TransactionState::SHRINKING);
        }
        break;
      case IsolationLevel::READ_UNCOMMITTED:
        if (opt.value() == LockMode::EXCLUSIVE) {
          txn->SetState(TransactionState::SHRINKING);
        } else {  // 读未提交模式不支持共享锁，未定义行为
          txn->SetState(TransactionState::ABORTED);
          throw TransactionAbortException(txn->GetTransactionId(), AbortReason::LOCK_SHARED_ON_READ_UNCOMMITTED);
        }
    }
  }
  // 释放事务对应的锁集合
  UPDATE_TXN_TABLE_LOCK_SET(txn, oid, opt.value(), erase);
  // 找到当前事务的锁请求并释放
  lrq->Remove(txn->GetTransactionId());
  return true;
}

auto LockManager::LockRow(Transaction *txn, LockMode lock_mode, const table_oid_t &oid, const RID &rid) -> bool {
  // 不支持行级意图锁
  if (lock_mode != LockMode::SHARED && lock_mode != LockMode::EXCLUSIVE) {
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::ATTEMPTED_INTENTION_LOCK_ON_ROW);
  }
  // 读未提交模式不支持共享锁
  if (txn->GetIsolationLevel() == IsolationLevel::READ_UNCOMMITTED && lock_mode != LockMode::EXCLUSIVE) {
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::LOCK_SHARED_ON_READ_UNCOMMITTED);
  }
  // READ_COMMITTED允许在SHRINKING阶段获取共享锁
  if (txn->GetState() == TransactionState::SHRINKING &&
      !(txn->GetIsolationLevel() == IsolationLevel::READ_COMMITTED && lock_mode == LockMode::SHARED)) {
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::LOCK_ON_SHRINKING);
  }
  // 检查是否已获取上层表的锁（锁类型需要匹配）
  table_lock_map_latch_.lock();
  if (table_lock_map_.count(oid) == 0) {
    table_lock_map_latch_.unlock();
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::TABLE_LOCK_NOT_PRESENT);
  }
  auto &t = table_lock_map_[oid];
  t->latch_.lock();
  table_lock_map_latch_.unlock();
  auto opt = t->HasLock(txn->GetTransactionId());
  t->latch_.unlock();
  // 注：SIX具有表级共享，行级排他的特性，获取了该锁的事务可以读取整个表的数据但不能修改表的元数据，并且在需要修改某一行时需要先获取该行的X锁
  // 因此在获取了SIX后原则上无需再获取行级S锁，但此处为便于理解依然设定SIX->S锁的转换是可行的
  if (!opt || !LEVEL_MATCH[static_cast<int>(lock_mode)][static_cast<int>(opt.value())]) {  // 未获取表锁或表锁类型不兼容
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::TABLE_LOCK_NOT_PRESENT);
  }
  row_lock_map_latch_.lock();
  if (row_lock_map_.count(rid) == 0) {  // 目标资源不存在，创建新的请求队列
    row_lock_map_.emplace(rid, std::make_shared<LockRequestQueue>());
  }
  auto &lrq = row_lock_map_[rid];
  std::unique_lock latch(lrq->latch_);
  row_lock_map_latch_.unlock();
  bool flag;
  try {
    flag = lrq->CheckUpgrade(txn, lock_mode, false);
  } catch (TransactionAbortException &e) {
    throw e;
  }
  if (!flag) {
    return true;
  }
  auto rlr = std::make_shared<LockRequest>(txn->GetTransactionId(), lock_mode, oid, rid);
  lrq->request_queue_.emplace_back(rlr);
  while (!lrq->GrantLock(rlr.get())) {
    lrq->cv_.wait(latch);
    if (txn->GetState() == TransactionState::ABORTED) {  // 中途终止
      if (lrq->upgrading_ == txn->GetTransactionId()) {
        lrq->upgrading_ = INVALID_TXN_ID;
      }
      lrq->Remove(txn->GetTransactionId());
      return false;
    }
  }
  lrq->holders_[txn->GetTransactionId()] = lock_mode;
  rlr->granted_ = true;
  if (txn->GetTransactionId() == lrq->upgrading_) {
    lrq->upgrading_ = INVALID_TXN_ID;  // 升级完成，还原升级事务ID
  }
  // 事务的锁队列加入对应的行锁（注：意图锁先前已作为非法情况特判掉，此处只会有两种普通锁模式）
  UPDATE_TXN_ROW_LOCK_SET(txn, oid, rid, lock_mode, insert);
  return true;
}

auto LockManager::UnlockRow(Transaction *txn, const table_oid_t &oid, const RID &rid) -> bool {
  // 确保事务持有对该行的锁
  row_lock_map_latch_.lock();
  if (row_lock_map_.count(rid) == 0) {
    row_lock_map_latch_.unlock();
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::ATTEMPTED_UNLOCK_BUT_NO_LOCK_HELD);
  }
  auto &lrq = row_lock_map_[rid];
  std::lock_guard latch(lrq->latch_);
  row_lock_map_latch_.unlock();
  auto opt = lrq->HasLock(txn->GetTransactionId());
  if (!opt) {
    txn->SetState(TransactionState::ABORTED);
    throw TransactionAbortException(txn->GetTransactionId(), AbortReason::ATTEMPTED_UNLOCK_BUT_NO_LOCK_HELD);
  }
  // 行锁只有S/X锁
  if (txn->GetState() != TransactionState::COMMITTED && txn->GetState() != TransactionState::ABORTED) {
    switch (txn->GetIsolationLevel()) {
      case IsolationLevel::REPEATABLE_READ:
        txn->SetState(TransactionState::SHRINKING);
        break;
      case IsolationLevel::READ_COMMITTED:
        if (opt.value() == LockMode::EXCLUSIVE) {
          txn->SetState(TransactionState::SHRINKING);
        }
        break;
      case IsolationLevel::READ_UNCOMMITTED:
        if (opt.value() == LockMode::EXCLUSIVE) {
          txn->SetState(TransactionState::SHRINKING);
        } else {  // 读未提交模式不支持共享锁，未定义行为
          txn->SetState(TransactionState::ABORTED);
          throw TransactionAbortException(txn->GetTransactionId(), AbortReason::LOCK_SHARED_ON_READ_UNCOMMITTED);
        }
    }
  }
  // 释放事务对应的锁集合元素
  UPDATE_TXN_ROW_LOCK_SET(txn, oid, rid, opt.value(), erase);
  // 删除当前事务的锁请求
  lrq->Remove(txn->GetTransactionId());
  return true;
}

void LockManager::AddEdge(txn_id_t t1, txn_id_t t2) { waits_for_[t1].insert(t2); }

void LockManager::RemoveEdge(txn_id_t t1, txn_id_t t2) { waits_for_[t1].erase(t2); }

auto LockManager::HasCycle(txn_id_t *txn_id) -> bool {
  // dfs判断有向图环
  *txn_id = INVALID_TXN_ID;
  std::unordered_set<txn_id_t> visited;  // 记录已访问过的所有点
  std::unordered_set<txn_id_t> rec_stk;  // 记录当前路径上所有点
  std::function<bool(const txn_id_t)> dfs = [&](const txn_id_t u) -> bool {
    visited.insert(u);
    rec_stk.insert(u);
    for (const auto &v : waits_for_[u]) {
      if (visited.count(v) == 0 && dfs(v)) {  // dfs遍历图
        return true;
      }
      if (rec_stk.count(v) != 0) {  // 发现环
        *txn_id = u;                // 由于访问顺序是从小到大，因此此时u点一定是环中tid最大点
        return true;
      }
    }
    rec_stk.erase(u);
    return false;
  };

  return std::any_of(waits_for_.begin(), waits_for_.end(), [&](const auto &p) { return dfs(p.first); });
}

auto LockManager::GetEdgeList() -> std::vector<std::pair<txn_id_t, txn_id_t>> {
  std::vector<std::pair<txn_id_t, txn_id_t>> edges;
  for (const auto &[t1, t2s] : waits_for_) {
    for (const auto &t2 : t2s) {
      edges.emplace_back(t1, t2);
    }
  }
  return edges;
}

void LockManager::RunCycleDetection() {
  while (enable_cycle_detection_) {
    std::this_thread::sleep_for(cycle_detection_interval);
    {  // TODO(students): detect deadlock
      // 记录每个事务等待的表和行id
      std::unordered_map<txn_id_t, std::unordered_set<table_oid_t>> table_waits_map;
      std::unordered_map<txn_id_t, std::unordered_set<RID>> row_waits_map;
      // 在每次检测时动态构建构建图
      table_lock_map_latch_.lock();
      for (const auto &[oid, lrq] : table_lock_map_) {
        std::lock_guard latch(lrq->latch_);
        for (const auto &t1 : lrq->request_queue_) {
          if (t1->granted_) {
            continue;
          }
          for (const auto &t2 : lrq->request_queue_) {
            if (t2->granted_) {  // t1在等待t2持有的对于当前资源的锁
              AddEdge(t1->txn_id_, t2->txn_id_);
              table_waits_map[t1->txn_id_].insert(oid);
            }
          }
        }
      }
      table_lock_map_latch_.unlock();
      row_lock_map_latch_.lock();
      for (const auto &[rid, lrq] : row_lock_map_) {
        std::lock_guard latch(lrq->latch_);
        for (const auto &t1 : lrq->request_queue_) {
          if (t1->granted_) {
            continue;
          }
          for (const auto &t2 : lrq->request_queue_) {
            if (t2->granted_) {
              AddEdge(t1->txn_id_, t2->txn_id_);
              row_waits_map[t1->txn_id_].insert(rid);
            }
          }
        }
      }
      row_lock_map_latch_.unlock();
      // 检测死锁
      txn_id_t victim_id;
      while (HasCycle(&victim_id)) {
        auto victim_txn = TransactionManager::GetTransaction(victim_id);
        victim_txn->SetState(TransactionState::ABORTED);  // 终止该事务
        // 移除与事务相关的所有边
        waits_for_.erase(victim_id);
        for (auto &[_, t2s] : waits_for_) {
          t2s.erase(victim_id);
        }
        // 唤醒所有锁队列中被阻塞的victim事务
        for (const auto &oid : table_waits_map[victim_id]) {
          table_lock_map_[oid]->cv_.notify_all();
        }
        for (const auto &rid : row_waits_map[victim_id]) {
          row_lock_map_[rid]->cv_.notify_all();
        }
      }
      waits_for_.clear();  // 清空图
    }
  }
}

}  // namespace bustub
