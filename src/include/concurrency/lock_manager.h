//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// lock_manager.h
//
// Identification: src/include/concurrency/lock_manager.h
//
// Copyright (c) 2015-2019, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <algorithm>
#include <condition_variable>  // NOLINT
#include <list>
#include <map>
#include <memory>
#include <mutex>  // NOLINT
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/rid.h"
#include "concurrency/transaction.h"

namespace bustub {
// 定义用于更新事务表锁集合和行锁集合的宏
#define UPDATE_TXN_TABLE_LOCK_SET(txn, oid, mode, operate)              \
  switch ((mode)) {                                                     \
    case LockMode::SHARED:                                              \
      (txn)->GetSharedTableLockSet()->operate((oid));                   \
      break;                                                            \
    case LockMode::EXCLUSIVE:                                           \
      (txn)->GetExclusiveTableLockSet()->operate((oid));                \
      break;                                                            \
    case LockMode::INTENTION_SHARED:                                    \
      (txn)->GetIntentionSharedTableLockSet()->operate((oid));          \
      break;                                                            \
    case LockMode::INTENTION_EXCLUSIVE:                                 \
      (txn)->GetIntentionExclusiveTableLockSet()->operate((oid));       \
      break;                                                            \
    default:                                                            \
      (txn)->GetSharedIntentionExclusiveTableLockSet()->operate((oid)); \
  }
// !注：行级锁不存在意图锁模式
#define UPDATE_TXN_ROW_LOCK_SET(txn, oid, rid, mode, operate)   \
  switch ((mode)) {                                             \
    case LockMode::SHARED:                                      \
      (*(txn)->GetSharedRowLockSet())[(oid)].operate((rid));    \
      (txn)->GetSharedLockSet()->operate((rid));                \
      break;                                                    \
    case LockMode::EXCLUSIVE:                                   \
      (*(txn)->GetExclusiveRowLockSet())[(oid)].operate((rid)); \
      (txn)->GetExclusiveLockSet()->operate((rid));             \
    default:;                                                   \
  }

class TransactionManager;

/**
 * LockManager handles transactions asking for locks on records.
 */
class LockManager {
 public:
  enum class LockMode { SHARED, EXCLUSIVE, INTENTION_SHARED, INTENTION_EXCLUSIVE, SHARED_INTENTION_EXCLUSIVE };

  /**
   * Structure to hold a lock request.
   * This could be a lock request on a table OR a row.
   * For table lock requests, the rid_ attribute would be unused.
   */
  class LockRequest {
   public:
    LockRequest(txn_id_t txn_id, LockMode lock_mode, table_oid_t oid) /** Table lock request */
        : txn_id_(txn_id), lock_mode_(lock_mode), oid_(oid) {}
    LockRequest(txn_id_t txn_id, LockMode lock_mode, table_oid_t oid, RID rid) /** Row lock request */
        : txn_id_(txn_id), lock_mode_(lock_mode), oid_(oid), rid_(rid) {}

    /** Txn_id of the txn requesting the lock */
    txn_id_t txn_id_;
    /** Locking mode of the requested lock */
    LockMode lock_mode_;
    /** Oid of the table for a table lock; oid of the table the row belong to for a row lock */
    table_oid_t oid_;
    /** Rid of the row for a row lock; unused for table locks */
    RID rid_;
    /** Whether the lock has been granted or not */
    bool granted_{false};
  };

  class LockRequestQueue {
   public:
    /** List of lock requests for the same resource (table or row) */
    std::list<std::shared_ptr<LockRequest>> request_queue_;
    /** For notifying blocked transactions on this rid */
    std::condition_variable cv_;
    /** txn_id of an upgrading transaction (if any) */
    txn_id_t upgrading_ = INVALID_TXN_ID;
    /** coordination */
    std::mutex latch_;
    /** 记录所有持有当前锁的事务以及对应的持有模式 */
    std::unordered_map<txn_id_t, LockMode> holders_;
    /** 检查给定的事务是否持有该锁，持有时返回持有模式，否则返回std::nullopt */
    auto HasLock(txn_id_t txn_id) -> std::optional<LockMode> {
      auto it = holders_.find(txn_id);
      if (it != holders_.end()) {
        return it->second;
      }
      return std::nullopt;
    }
    /**
     * 检查当前事务申请的是否是一个更新请求，若是则进行相应处理，发生错误时会抛出异常
     * 成功处理完毕返回true，若锁升级前后等级一致返回false表示需要上层函数直接返回
     * flag表示当前事务申请的是行级锁(false)还是表级锁(true)
     */
    auto CheckUpgrade(Transaction *txn, LockMode mode, bool flag) -> bool {
      // 检查当前事务是否为一个升级请求
      txn_id_t txn_id = txn->GetTransactionId();
      auto opt = HasLock(txn_id);
      if (!opt) {  // 当前事务未持有任何锁
        return true;
      }
      auto prev_mode = opt.value();  // 先前的持有模式
      if (prev_mode == mode) {       // 前后类型相等，不需任何操作直接返回
        return false;
      }
      if (upgrading_ != INVALID_TXN_ID && upgrading_ != txn_id) {  // 单个资源一次最多允许一个事务升级锁
        txn->SetState(TransactionState::ABORTED);
        throw TransactionAbortException(txn_id, AbortReason::UPGRADE_CONFLICT);
      }
      int from = static_cast<int>(prev_mode);
      int to = static_cast<int>(mode);
      if (!UPGRADEABLE[from][to]) {  // 升级类型不匹配
        txn->SetState(TransactionState::ABORTED);
        throw TransactionAbortException(txn_id, AbortReason::INCOMPATIBLE_UPGRADE);
      }
      // 类型匹配，可以升级
      // !注：此时事务一定持有对该资源的锁（也即req->granted_一定为true），因为事务还未持有对该资源的锁时一定会被阻塞在当前线程中无法获取另一个锁（一个事务代表一个线程）
      upgrading_ = txn_id;
      holders_.erase(txn_id);  // 释放旧锁
      table_oid_t oid;
      RID rid;
      for (const auto &r : request_queue_) {
        if (r->txn_id_ == txn_id) {
          oid = r->oid_;
          rid = r->rid_;
          request_queue_.remove(r);  // 从队列中删除该请求
          break;
        }
      }
      // 注意不要忘记修改相应的事务锁集合
      if (flag) {  // 表级锁
        UPDATE_TXN_TABLE_LOCK_SET(txn, oid, prev_mode, erase);
      } else {  // 行级锁
        UPDATE_TXN_ROW_LOCK_SET(txn, oid, rid, prev_mode, erase);
      }

      return true;
    }
    /* 检查给定的请求是否可以获取锁 */
    auto GrantLock(LockRequest *lr) -> bool {
      int from;
      int to = static_cast<int>(lr->lock_mode_);
      // 检查当前请求与其余已获取锁的请求是否冲突
      for (const auto &req : request_queue_) {
        if (!req->granted_) {  // 注：此时lr位于队列中
          continue;
        }
        from = static_cast<int>(req->lock_mode_);
        // 当前事务请求的锁与队列中已获取的锁类型不兼容，继续等待
        if (!COMPATIBLE[from][to]) {
          return false;
        }
      }
      // 存在锁升级请求，锁升级请求具有最高优先级
      if (upgrading_ != INVALID_TXN_ID) {
        return upgrading_ == lr->txn_id_;
      }
      //* 说明：由于锁的授予要遵循FIFO原则，并且在此基础上要同时授予所有满足要求的锁
      //* 因此要检查当前请求前面所有等待的请求是否可以被授予锁且当前请求是否与之兼容
      //* 若是，则当前请求依然具有最高优先级，可以直接被授予锁，否则就还要继续等待
      //* 这样做是为了避免饥饿现象，即某一位于前面位置的事务请求一直被阻塞而无法获取锁
      for (const auto &pre : request_queue_) {
        if (pre.get() == lr) {  // 只检查位于当前请求前面的所有请求
          break;
        }
        if (pre->granted_) {  // 只检查所有所有等待中的请求
          continue;
        }
        // 前面有还在等待的请求，按照FIFO原则此时不能被授予锁
        if (!GrantLock(pre.get())) {
          return false;
        }
        from = static_cast<int>(pre->lock_mode_);
        to = static_cast<int>(lr->lock_mode_);
        if (!COMPATIBLE[from][to]) {  // 锁类型与前面等待的事务不兼容
          return false;
        }
      }
      return true;  // 当前事务具有最高优先级，可以获取锁
    }
    /**
     * 删除给定txn_id对当前资源的请求
     * 注：每次删除一个请求时都要唤醒在该资源上等待的所有线程以使其可以获取锁
     */
    void Remove(txn_id_t txn_id) {
      for (const auto &req : request_queue_) {
        if (req->txn_id_ == txn_id) {
          request_queue_.remove(req);  // 删除该请求
          break;
        }
      }
      holders_.erase(txn_id);  // 删除持有锁的事务映射
      cv_.notify_all();        // 每次删除一个请求时都要通知等待的线程以允许新的锁请求
    }
  };

  /**
   * Creates a new lock manager configured for the deadlock detection policy.
   */
  LockManager() {
    enable_cycle_detection_ = true;
    cycle_detection_thread_ = new std::thread(&LockManager::RunCycleDetection, this);
  }

  ~LockManager() {
    enable_cycle_detection_ = false;
    cycle_detection_thread_->join();
    delete cycle_detection_thread_;
  }

  /**
   * [LOCK_NOTE]
   *
   * GENERAL BEHAVIOUR:
   *    Both LockTable() and LockRow() are blocking methods; they should wait till the lock is granted and then return.
   *    If the transaction was aborted in the meantime, do not grant the lock and return false.
   *
   *
   * MULTIPLE TRANSACTIONS:
   *    LockManager should maintain a queue for each resource; locks should be granted to transactions in a FIFO manner.
   *    If there are multiple compatible lock requests, all should be granted at the same time
   *    as long as FIFO is honoured.
   *
   * SUPPORTED LOCK MODES:
   *    Table locking should support all lock modes.
   *    Row locking should not support Intention locks. Attempting this should set the TransactionState as
   *    ABORTED and throw a TransactionAbortException (ATTEMPTED_INTENTION_LOCK_ON_ROW)
   *
   *
   * ISOLATION LEVEL:
   *    Depending on the ISOLATION LEVEL, a transaction should attempt to take locks:
   *    - Only if required, AND
   *    - Only if allowed
   *
   *    For instance S/IS/SIX locks are not required under READ_UNCOMMITTED, and any such attempt should set the
   *    TransactionState as ABORTED and throw a TransactionAbortException (LOCK_SHARED_ON_READ_UNCOMMITTED).
   *
   *    Similarly, X/IX locks on rows are not allowed if the the Transaction State is SHRINKING, and any such attempt
   *    should set the TransactionState as ABORTED and throw a TransactionAbortException (LOCK_ON_SHRINKING).
   *
   *    REPEATABLE_READ:
   *        The transaction is required to take all locks.
   *        All locks are allowed in the GROWING state
   *        No locks are allowed in the SHRINKING state
   *
   *    READ_COMMITTED:
   *        The transaction is required to take all locks.
   *        All locks are allowed in the GROWING state
   *        Only IS, S locks are allowed in the SHRINKING state
   *
   *    READ_UNCOMMITTED:
   *        The transaction is required to take only IX, X locks.
   *        X, IX locks are allowed in the GROWING state.
   *        S, IS, SIX locks are never allowed
   *
   *
   * MULTILEVEL LOCKING:
   *    While locking rows, Lock() should ensure that the transaction has an appropriate lock on the table which the row
   *    belongs to. For instance, if an exclusive lock is attempted on a row, the transaction must hold either
   *    X, IX, or SIX on the table. If such a lock does not exist on the table, Lock() should set the TransactionState
   *    as ABORTED and throw a TransactionAbortException (TABLE_LOCK_NOT_PRESENT)
   *
   *
   * LOCK UPGRADE:
   *    Calling Lock() on a resource that is already locked should have the following behaviour:
   *    - If requested lock mode is the same as that of the lock presently held,
   *      Lock() should return true since it already has the lock.
   *    - If requested lock mode is different, Lock() should upgrade the lock held by the transaction.
   *
   *    A lock request being upgraded should be prioritised over other waiting lock requests on the same resource.
   *
   *    While upgrading, only the following transitions should be allowed:
   *        IS -> [S, X, IX, SIX]
   *        S -> [X, SIX]
   *        IX -> [X, SIX]
   *        SIX -> [X]
   *    Any other upgrade is considered incompatible, and such an attempt should set the TransactionState as ABORTED
   *    and throw a TransactionAbortException (INCOMPATIBLE_UPGRADE)
   *
   *    Furthermore, only one transaction should be allowed to upgrade its lock on a given resource.
   *    Multiple concurrent lock upgrades on the same resource should set the TransactionState as
   *    ABORTED and throw a TransactionAbortException (UPGRADE_CONFLICT).
   *
   *
   * BOOK KEEPING:
   *    If a lock is granted to a transaction, lock manager should update its
   *    lock sets appropriately (check transaction.h)
   */

  /**
   * [UNLOCK_NOTE]
   *
   * GENERAL BEHAVIOUR:
   *    Both UnlockTable() and UnlockRow() should release the lock on the resource and return.
   *    Both should ensure that the transaction currently holds a lock on the resource it is attempting to unlock.
   *    If not, LockManager should set the TransactionState as ABORTED and throw
   *    a TransactionAbortException (ATTEMPTED_UNLOCK_BUT_NO_LOCK_HELD)
   *
   *    Additionally, unlocking a table should only be allowed if the transaction does not hold locks on any
   *    row on that table. If the transaction holds locks on rows of the table, Unlock should set the Transaction State
   *    as ABORTED and throw a TransactionAbortException (TABLE_UNLOCKED_BEFORE_UNLOCKING_ROWS).
   *
   *    Finally, unlocking a resource should also grant any new lock requests for the resource (if possible).
   *
   * TRANSACTION STATE UPDATE
   *    Unlock should update the transaction state appropriately (depending upon the ISOLATION LEVEL)
   *    Only unlocking S or X locks changes transaction state.
   *
   *    REPEATABLE_READ:
   *        Unlocking S/X locks should set the transaction state to SHRINKING
   *
   *    READ_COMMITTED:
   *        Unlocking X locks should set the transaction state to SHRINKING.
   *        Unlocking S locks does not affect transaction state.
   *
   *   READ_UNCOMMITTED:
   *        Unlocking X locks should set the transaction state to SHRINKING.
   *        S locks are not permitted under READ_UNCOMMITTED.
   *            The behaviour upon unlocking an S lock under this isolation level is undefined.
   *
   *
   * BOOK KEEPING:
   *    After a resource is unlocked, lock manager should update the transaction's lock sets
   *    appropriately (check transaction.h)
   */

  /**
   * Acquire a lock on table_oid_t in the given lock_mode.
   * If the transaction already holds a lock on the table, upgrade the lock
   * to the specified lock_mode (if possible).
   *
   * This method should abort the transaction and throw a
   * TransactionAbortException under certain circumstances.
   * See [LOCK_NOTE] in header file.
   *
   * @param txn the transaction requesting the lock upgrade
   * @param lock_mode the lock mode for the requested lock
   * @param oid the table_oid_t of the table to be locked in lock_mode
   * @return true if the upgrade is successful, false otherwise
   */
  auto LockTable(Transaction *txn, LockMode lock_mode, const table_oid_t &oid) noexcept(false) -> bool;

  /**
   * Release the lock held on a table by the transaction.
   *
   * This method should abort the transaction and throw a
   * TransactionAbortException under certain circumstances.
   * See [UNLOCK_NOTE] in header file.
   *
   * @param txn the transaction releasing the lock
   * @param oid the table_oid_t of the table to be unlocked
   * @return true if the unlock is successful, false otherwise
   */
  auto UnlockTable(Transaction *txn, const table_oid_t &oid) -> bool;

  /**
   * Acquire a lock on rid in the given lock_mode.
   * If the transaction already holds a lock on the row, upgrade the lock
   * to the specified lock_mode (if possible).
   *
   * This method should abort the transaction and throw a
   * TransactionAbortException under certain circumstances.
   * See [LOCK_NOTE] in header file.
   *
   * @param txn the transaction requesting the lock upgrade
   * @param lock_mode the lock mode for the requested lock
   * @param oid the table_oid_t of the table the row belongs to
   * @param rid the RID of the row to be locked
   * @return true if the upgrade is successful, false otherwise
   */
  auto LockRow(Transaction *txn, LockMode lock_mode, const table_oid_t &oid, const RID &rid) -> bool;

  /**
   * Release the lock held on a row by the transaction.
   *
   * This method should abort the transaction and throw a
   * TransactionAbortException under certain circumstances.
   * See [UNLOCK_NOTE] in header file.
   *
   * @param txn the transaction releasing the lock
   * @param rid the RID that is locked by the transaction
   * @param oid the table_oid_t of the table the row belongs to
   * @param rid the RID of the row to be unlocked
   * @return true if the unlock is successful, false otherwise
   */
  auto UnlockRow(Transaction *txn, const table_oid_t &oid, const RID &rid) -> bool;

  /*** Graph API ***/

  /**
   * Adds an edge from t1 -> t2 from waits for graph.
   * @param t1 transaction waiting for a lock
   * @param t2 transaction being waited for
   */
  auto AddEdge(txn_id_t t1, txn_id_t t2) -> void;

  /**
   * Removes an edge from t1 -> t2 from waits for graph.
   * @param t1 transaction waiting for a lock
   * @param t2 transaction being waited for
   */
  auto RemoveEdge(txn_id_t t1, txn_id_t t2) -> void;

  /**
   * Checks if the graph has a cycle, returning the newest transaction ID in the cycle if so.
   * @param[out] txn_id if the graph has a cycle, will contain the newest transaction ID
   * @note the newest transaction namely the transaction which ID is biggest
   * @return false if the graph has no cycle, otherwise stores the newest transaction ID in the cycle to txn_id
   */
  auto HasCycle(txn_id_t *txn_id) -> bool;

  /**
   * @return all edges in current waits_for graph
   */
  auto GetEdgeList() -> std::vector<std::pair<txn_id_t, txn_id_t>>;

  /**
   * Runs cycle detection in the background.
   */
  auto RunCycleDetection() -> void;

 private:
  /** Fall 2022 */
  /** 兼容性矩阵，用于检查两锁之间是否兼容 */
  static const bool COMPATIBLE[][5];
  /** 检查i到j的升级是否合法 */
  static const bool UPGRADEABLE[][5];
  /** 检查行级别的i锁是否可以从表级别的j锁合法转移 */
  static const bool LEVEL_MATCH[][5];
  /** Structure that holds lock requests for a given table oid */
  std::unordered_map<table_oid_t, std::shared_ptr<LockRequestQueue>> table_lock_map_;
  /** Coordination */
  std::mutex table_lock_map_latch_;

  /** Structure that holds lock requests for a given RID */
  std::unordered_map<RID, std::shared_ptr<LockRequestQueue>> row_lock_map_;
  /** Coordination */
  std::mutex row_lock_map_latch_;

  std::atomic<bool> enable_cycle_detection_;
  std::thread *cycle_detection_thread_;
  /** Waits-for graph representation. */
  /** 为了能够从小到大遍历事务id因此选用红黑树 */
  std::map<txn_id_t, std::set<txn_id_t>> waits_for_;
  std::mutex waits_for_latch_;
};

}  // namespace bustub
