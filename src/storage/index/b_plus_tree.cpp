#include <string>

#include "common/exception.h"
#include "common/logger.h"
#include "common/rid.h"
#include "storage/index/b_plus_tree.h"
#include "storage/page/header_page.h"

namespace bustub {
INDEX_TEMPLATE_ARGUMENTS
BPLUSTREE_TYPE::BPlusTree(std::string name, BufferPoolManager *buffer_pool_manager, const KeyComparator &comparator,
                          int leaf_max_size, int internal_max_size)
    : index_name_(std::move(name)),
      root_page_id_(INVALID_PAGE_ID),
      buffer_pool_manager_(buffer_pool_manager),
      comparator_(comparator),
      leaf_max_size_(leaf_max_size),
      internal_max_size_(internal_max_size),
      void_iterator_(nullptr, -1, nullptr) {}

/*
 * Helper function to decide whether current b+tree is empty
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::IsEmpty() const -> bool { return root_page_id_.load() == INVALID_PAGE_ID; }
/*****************************************************************************
 * CONCURRENCY CONTROL
 *****************************************************************************/
/**
 * 判断给定的页面是否安全（即不会发生分裂/合并/借取）
 * @note :
 * 删除模式下发生借取属于比较特殊的情况，此时父结点大小不会改变，但后续会修改父节点的键值对，此处为避免特判以及读取页面等开销，还是选择将此种情况认定为不安全，交由后续处理
 * @param page : 待判断页面的指针
 * @param mode : 访问模式，用于判断页面是否安全
 * @return : 页面是否安全
 */
INDEX_TEMPLATE_ARGUMENTS
inline auto BPLUSTREE_TYPE::IsSafe(LeafPage *page, AccessMode mode) const -> bool {
  // 判断页面是否处于安全状态（页面安全指添加/删除一个元素后不会引起分裂/合并）
  switch (mode) {
    case AccessMode::INSERT:  // 叶页面是插入后判断，因此不安全状态的大小需要减一
      return page->GetSize() < (page->GetMaxSize() - static_cast<int>(page->IsLeafPage()));
    case AccessMode::REMOVE:  // 根页面大小下限为2(为内部页时)/1(为叶页时)
      return page->GetSize() > (page->IsRootPage() ? 2 - page->IsLeafPage() : page->GetMinSize());
    default:  // 读模式默认安全
      return true;
  }
}

/**
 * 释放所有位于PageSet中的页面锁，并删除位于DeletePageSet中的页面，nullptr代表根锁
 * @param transaction : 事务指针，用于记录被上锁的页面
 */
INDEX_TEMPLATE_ARGUMENTS
inline void BPLUSTREE_TYPE::ReleaseAllPages(Transaction *transaction) {
  if (transaction == nullptr) {  // 空指针说明是来自查找模式的调用，直接返回
    return;
  }
  auto *page_queue = transaction->GetPageSet().get();
  auto *del_queue = transaction->GetDeletedPageSet().get();
  while (!page_queue->empty()) {
    auto *page = page_queue->front();  // 从头到尾释放页面
    page_queue->pop_front();
    if (page == nullptr) {
      root_latch_.unlock();  // 解锁根锁
      continue;
    }
    RELEASE_PAGE_W(page, false);                    // 此处释放的只会是写锁
    if (del_queue->count(page->GetPageId()) > 0) {  // 删除被标记页面
      buffer_pool_manager_->DeletePage(page->GetPageId());
    }
  }
}

/**
 * 基本的latchcrabing策略总是会在根结点排斥所有写操作，为了加速对b+树页面的并发访问，先使用乐观的方式对路径上的所有页面加读锁，当发现有页面存在不安全状态时释放当前节点，重新使用悲观策略获取页面（即查找操作上读锁，插入/删除操作上写锁），这个策略基于不安全状态总是稀少的的假设，对于页容量较大的情况的优化效果会极其显著
 * 实际测试评分后发现出现了使用该策略后效率更差的的情况，因此对于最终的测试评分暂时搁置
 * @param key : 待查找的键值
 * @param mode : 访问模式，作为页面加锁的依据
 * @return : 找到的叶子元素的指针，发现有页面不安全时返回nullptr
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::OptimismFindLeafPage(const KeyType &key, AccessMode mode) -> LeafPage * {
  root_latch_.lock();
  auto *leaf = reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(root_page_id_.load()));
  if (!IsSafe(leaf, mode)) {  // 发现根结点不安全时，直接释放根锁并返回
    root_latch_.unlock();
    // !每次fetch页面后一定不要忘记unpin，否则会导致buffer pool页面堆积从而无法驱逐页面
    buffer_pool_manager_->UnpinPage(leaf->GetPageId(), false);
    return nullptr;
  }
  if (leaf->IsLeafPage()) {  // 根为叶子，直接返回
    LOCK_PAGE(leaf, mode);   // 锁住根页
    root_latch_.unlock();
    return leaf;
  }
  reinterpret_cast<Page *>(leaf)->RLatch();  // 上读锁（此时leaf一定不为叶结点）
  root_latch_.unlock();                      // 解开根锁
  for (;;) {  // 循环直到找到叶页面时中断（注：每次进入循环时leaf一定是内部页）
    auto *inter = reinterpret_cast<InternalPage *>(leaf);
    int ne_idx = BinSearchPage(inter, key);  // 目标子结点的位置
    leaf =
        reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(inter->ValueAt(ne_idx)));  // 根据索引继续向下查找
    if (!IsSafe(leaf, mode)) {       // 子结点不安全时，直接释放父结点并返回空
      RELEASE_PAGE_R(inter, false);  // 父结点一定是内部页，因此持有的一定是读锁
      buffer_pool_manager_->UnpinPage(leaf->GetPageId(), false);
      return nullptr;
    }
    if (leaf->IsLeafPage()) {  // 找到叶子结点，退出
      LOCK_PAGE(leaf, mode);
      RELEASE_PAGE_R(inter, false);
      break;
    }
    reinterpret_cast<Page *>(leaf)->RLatch();  // 子结点不为叶结点，上读锁
    RELEASE_PAGE_R(inter, false);              // 释放父结点（注意上锁和释放顺序不可颠倒）
  }
  return leaf;
}

/*****************************************************************************
 * SEARCH
 *****************************************************************************/
/**
 * 用于协助在页面中对键进行二分查找的辅助函数
 * 两个重载版本一个处理内部页面，一个处理叶子页面
 * 注：该函数总是在page的锁被持有的情况下调用
 * @param page : 内部页面或叶子页面指针
 * @param key : 待查找的键值
 * @return : 返回找到的元素的索引，如果找不到则返回-1
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::BinSearchPage(InternalPage *page, const KeyType &key) const -> int {
  // 叶结点从第一个元素开始搜索，内部结点从第二个元素开始搜索（第一个元素恒为无效）
  int left = 1 - static_cast<int>(page->IsLeafPage());
  int right = page->GetSize() - 1;
  while (left < right) {  // 找到第一个严格大于给定key的位置
    int mid = (left + right) / 2;
    if (comparator_(page->KeyAt(mid), key) > 0) {
      right = mid;
    } else {
      left = mid + 1;
    }
  }
  // 当前二分的位置已经小于等于key时无需改变left的位置，否则需要前移一位
  return comparator_(page->KeyAt(left), key) > 0 ? left - 1 : left;
}

INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::BinSearchPage(LeafPage *page, const KeyType &key) const -> int {
  int left = 0;
  int right = page->GetSize() - 1;
  while (left < right) {  // 找到第一个严格大于给定key的位置
    int mid = (left + right) / 2;
    if (comparator_(page->KeyAt(mid), key) > 0) {
      right = mid;
    } else {
      left = mid + 1;
    }
  }
  return comparator_(page->KeyAt(left), key) > 0 ? left - 1 : left;
}

/**
 * 找到并返回给定key对应的叶子结点。采用latch
 * crabing策略，对于查找操作，每次获取完子结点的的锁后释放父结点的锁，对于删除和插入操作将所有上锁的祖先结点放到一个事务队列中，对子结点上锁并确认其安全后解锁所有祖先结点，直到找到叶子结点为止。该版本也是乐观->悲观策略的悲观版本（原始版本）
 * @param key : 待查找的键值
 * @param transaction : 事务指针，用于记录被上锁的页面
 * @param mode : 访问模式，作为页面加锁的依据
 * @return : 找到的叶子元素的指针，未找到则返回nullptr
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::FindLeafPage(const KeyType &key, Transaction *transaction, AccessMode mode) -> LeafPage * {
  // auto *res = OptimismFindLeafPage(key, mode);
  // return res != nullptr ? res : PessimismFindLeafPage(key, transaction, mode);
  //* 采用改进的latch crabing策略（乐观->悲观策略）测试后发现效率大大降低，因此对于最终的测试评分继续沿用原始策略）
  root_latch_.lock();  // 先锁定对根的访问
  // 获取根页并先转成叶页面类型（方便后续处理）
  auto *leaf = reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(root_page_id_.load()));
  LOCK_PAGE(leaf, mode);     // 锁定根页
  if (IsSafe(leaf, mode)) {  // 根安全时释放根锁
    root_latch_.unlock();
  } else {                                 // 否则将根锁加入事务队列
    transaction->AddIntoPageSet(nullptr);  // 空指针代表根页
  }
  while (!leaf->IsLeafPage()) {                            // 不为叶页时，持续查找
    auto *inter = reinterpret_cast<InternalPage *>(leaf);  // 转成内部页类型
    int ne_idx = BinSearchPage(inter, key);                // 在当前页中查找目标键值对的位置
    leaf =
        reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(inter->ValueAt(ne_idx)));  // 根据索引继续向下查找
    // 此时inter和leaf为父子关系
    LOCK_PAGE(leaf, mode);     // 锁定子页面
    if (IsSafe(leaf, mode)) {  // 碰到安全的子结点时释放父结点以及所有祖先锁
      RELEASE_PAGE(inter, mode, false);
      ReleaseAllPages(transaction);
    } else {  // 否则将父结点加入事务队列
      transaction->AddIntoPageSet(reinterpret_cast<Page *>(inter));
    }
  }
  return leaf;  // 找到叶子结点并返回
}

/*
 * Return the only value that associated with input key
 * This method is used for point query
 * @return : true means key exists
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::GetValue(const KeyType &key, std::vector<ValueType> *result, Transaction *transaction) -> bool {
  if (IsEmpty()) {  // 树为空
    return false;
  }
  // 使用乐观策略（读模式）寻找叶结点，此时程序一定持有着叶结点的读锁
  auto *leaf = OptimismFindLeafPage(key, AccessMode::SEARCH);
  int idx = BinSearchPage(leaf, key);                        // 二分查找目标键值对的位置
  if (idx < 0 || comparator_(leaf->KeyAt(idx), key) != 0) {  // key不存在
    RELEASE_PAGE_R(leaf, false);
    return false;
  }
  // 找到对应的值加入结果
  result->emplace_back(leaf->ValueAt(idx));
  RELEASE_PAGE_R(leaf, false);  // 解锁并释放页面
  return true;
}

/*****************************************************************************
 * INSERTION
 *****************************************************************************/
/**
 * 对内部页面插入来自其儿子节点更新后的键值对，并在页面超出大小上限时执行分裂并递归插入到父结点
 * @param page_id : 被调整的内部页面的ID
 * @param key : 待插入的键值
 * @param lchi : 待插入的左孩子页面的ID，用于更新key前面的元素的value
 * @param rchi : 待插入的右孩子页面的ID，与key一起组成键值对插入到当前页面
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::InsertInternal(page_id_t page_id, KeyType key, page_id_t lchi, page_id_t rchi) {
  //* case 1 : 分裂来自根页面，需要创建新根页面，lchi/rchi为左右孩子页面的ID
  // 注意此时由于根节点不安全，根锁一定被持有中，后续会在事务队列中被释放
  if (page_id == INVALID_PAGE_ID) {
    // 创建新根页面并初始化同时更新相关信息，此时申请的页面恒为内部页面
    page_id_t new_root_id{};
    auto *new_root = reinterpret_cast<InternalPage *>(buffer_pool_manager_->NewPage(&new_root_id));
    root_page_id_.store(new_root_id);
    UpdateRootPageId(0);  // 更新根页面id
    new_root->Init(new_root_id, INVALID_PAGE_ID, internal_max_size_);
    new_root->InsertPair(0, {{}, lchi});   // 内部页的第一个键恒为无效
    new_root->InsertPair(1, {key, rchi});  // 注：内部页面和叶页面的Size存储的都是键值对个数
    // 修改两子页面的父结点为新创建的根页面
    MODIFY_PARENT(lchi, new_root_id);
    MODIFY_PARENT(rchi, new_root_id);
    buffer_pool_manager_->UnpinPage(new_root_id, true);
    return;
  }
  //* case 2 : 向内部结点插入新元素
  // !注：由于子结点发生了分裂（不安全），因此此处获得的作为父结点的内部页的锁一定被持有
  auto *inter = reinterpret_cast<InternalPage *>(buffer_pool_manager_->FetchPage(page_id));  // 获取对应的内部页面
  int idx = BinSearchPage(inter, key);  // idx+1为被插入的位置
  // 内部页面的有效键个数少一个，因此如果页面已满，需要在插入前分裂
  if (inter->GetSize() == inter->GetMaxSize()) {  // 需要分裂
    page_id_t left_pgid = page_id;                // 当前页面作为左页面，新页面作为右页面
    page_id_t right_pgid{};
    // 申请新页面用于承接原页面[maxsz/2,maxsz)部分的元素
    // 由于上面的父节点的锁也是被持有的，因此新页面一定安全，无需上锁
    auto *new_pg = reinterpret_cast<InternalPage *>(buffer_pool_manager_->NewPage(&right_pgid));
    new_pg->Init(right_pgid, inter->GetParentPageId(), internal_max_size_);  // 分裂后的两页面共享一个父结点
    int mid = inter->GetMinSize() - 1;  // 分裂的边界，mid指向分裂后右页面的起始元素
    auto *insert_pg = inter;            // 指向key将要插入到的页
    insert_pg->SetValueAt(idx, lchi);   // 修改被插入位置左侧元素的儿子指针
    if (idx + 1 > mid) {                // 新元素需要被插入到右页，调整下标和页指针
      idx -= ++mid;
      insert_pg = new_pg;
      MODIFY_PARENT(rchi, right_pgid);  // 修改右儿子的父节点id
    }
    // 移动左页面的后半部分元素到右页面并更新所有被移动元素的父页id信息
    for (int i = mid, j = 0; i < inter->GetSize(); i++, j++) {
      new_pg->SetKVPairAt(j, inter->KVPairAt(i));
      MODIFY_PARENT(new_pg->ValueAt(j), right_pgid);
    }
    // 更新页面大小信息
    inter->SetSize(mid);
    new_pg->SetSize(inter->GetMaxSize() - mid);
    // 插入键
    insert_pg->InsertPair(idx + 1, {key, rchi});
    buffer_pool_manager_->UnpinPage(right_pgid, true);
    InsertInternal(inter->GetParentPageId(), new_pg->KeyAt(0), left_pgid,
                   right_pgid);  // 递归更新，直到不会发生分裂为止
  } else {                       // 直接插入新元素
    inter->InsertPair(idx + 1, {key, rchi});
    inter->SetValueAt(idx, lchi);
  }
  // 解锁当前页并设置脏标识
  buffer_pool_manager_->UnpinPage(page_id, true);
}

/*
 * Insert constant key & value pair into b+ tree
 * if current tree is empty, start new tree, update root page id and insert
 * entry, otherwise insert into leaf page.
 * @return: since we only support unique key, if user try to insert duplicate
 * keys return false, otherwise return true.
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Insert(const KeyType &key, const ValueType &value, Transaction *transaction) -> bool {
  /** 若树为空，则创建一个新的树根并插入 */
  root_latch_.lock();  // 锁住对根的访问避免多个插入创建多个根
  if (IsEmpty()) {
    page_id_t new_root_id{};
    auto *root = reinterpret_cast<LeafPage *>(buffer_pool_manager_->NewPage(&new_root_id));  // 新根页初始为叶子页面
    root_page_id_.store(new_root_id);
    UpdateRootPageId(0);                                       // 更新根页id
    begin_page_id_ = new_root_id;                              // 起始页id
    root->Init(new_root_id, INVALID_PAGE_ID, leaf_max_size_);  // 初始化
    root->InsertPair(0, {key, value});                         // 插入第一个元素
    buffer_pool_manager_->UnpinPage(new_root_id, true);
    root_latch_.unlock();  // 解锁对根的访问
    return true;
  }
  root_latch_.unlock();
  /** 向下查找到key对应的叶结点 */
  auto *leaf = FindLeafPage(key, transaction, AccessMode::INSERT);
  int idx = BinSearchPage(leaf, key);  // idx指向第一个小于等于给定key的键值对
  if (idx >= 0 && comparator_(leaf->KeyAt(idx), key) == 0) {
    ReleaseAllPages(transaction);  // 解锁所有先前锁定的页面（包括根锁）
    RELEASE_PAGE_W(leaf, false);
    return false;  // 不支持重复key
  }
  /** 执行插入并分别处理不同情况 (注：此时的插入一定在叶结点进行，因此先插入再判断) */
  leaf->InsertPair(idx + 1, {key, value});      // 插入新元素
  if (leaf->GetSize() == leaf->GetMaxSize()) {  // 大小超限，需要分裂
    page_id_t left_pgid = leaf->GetPageId();
    page_id_t right_pgid{};
    auto *new_pg =
        reinterpret_cast<LeafPage *>(buffer_pool_manager_->NewPage(&right_pgid));  // 原页面作为左页面，新页面作为右页面
    // 初始化新页面，更新兄弟指针，两页面共享父页面
    new_pg->Init(right_pgid, leaf->GetParentPageId(), leaf_max_size_);
    new_pg->SetNextPageId(leaf->GetNextPageId());
    leaf->SetNextPageId(right_pgid);  // 更新两个页面的兄弟指针
    int mid = leaf->GetMinSize();
    // 拷贝元素到右页面
    for (int i = mid, j = 0; i < leaf->GetSize(); i++, j++) {
      new_pg->SetKVPairAt(j, leaf->KVPairAt(i));
    }
    // 更新页面大小信息
    leaf->SetSize(mid);
    new_pg->SetSize(leaf->GetMaxSize() - mid);
    // 中间元素提出到父结点中
    InsertInternal(leaf->GetParentPageId(), new_pg->KeyAt(0), left_pgid, right_pgid);
    buffer_pool_manager_->UnpinPage(right_pgid, true);
  }
  ReleaseAllPages(transaction);  // 解锁所有先前锁定的页面
  RELEASE_PAGE_W(leaf, true);    // 释放原页面
  return true;
}

/*****************************************************************************
 * REMOVE
 *****************************************************************************/
/**
 * Adjust函数专门用于执行删除后大小不满足平衡条件时对页面执行重平衡调整
 * 两个重载版本一个处理叶子页面，一个处理内部页面
 * @param cur : 待调整页面的指针
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::Adjust(LeafPage *cur, Transaction *transaction) {
  //* 进入程序时，程序保证cur的写锁一定被持有
  //* 注：由于程序采用了latch crabing策略，因此此处获得的parent页面的写锁也一定被持有
  //* 并且由于Remove中已经特判cur为根的情况，此时获取的parent也一定是合法的内部结点
  auto *parent = reinterpret_cast<InternalPage *>(buffer_pool_manager_->FetchPage(cur->GetParentPageId()));
  int pos = BinSearchPage(parent, cur->KeyAt(0));  // 父结点中指向当前页面键值对的下标位置
  int lsib_idx = pos - 1;
  int rsib_idx = pos + 1;  // 左兄弟和右兄弟的下标
  /** 顺序：先借后合并，先左后右 */
  LeafPage *lsib = nullptr;
  LeafPage *rsib = nullptr;  // 左右兄弟页面
  //* case 1 : 借取
  if (lsib_idx >= 0) {  //* 1.1 : 先从左兄弟借取
    lsib = reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(parent->ValueAt(lsib_idx)));  // 获取左兄弟页面
    reinterpret_cast<Page *>(lsib)->WLatch();                                                         // 加写锁
    if (lsib->GetSize() > lsib->GetMinSize()) {  // 大小满足，可以借取
      // 借取左兄弟的最右元素
      auto elem = lsib->KVPairAt(lsib->GetSize() - 1);
      lsib->RemovePair(lsib->GetSize() - 1);
      RELEASE_PAGE_W(lsib, true);         // 尽早释放
      parent->SetKeyAt(pos, elem.first);  // 父结点中指向cur的key更新为借过来的新元素
      cur->InsertPair(0, elem);           // 新元素插入到cur的最左侧
      // 释放当前函数内获取的页面
      buffer_pool_manager_->UnpinPage(parent->GetPageId(), true);
      ReleaseAllPages(
          transaction);  // 借取请况下可以提前释放所有祖先结点（也作为对将借取视为不安全情况所导致的性能开销的补偿）
      return;
    }
  }
  if (rsib_idx < parent->GetSize()) {  //* 1.2 : 左兄弟不存在/借取失败，尝试从右兄弟借取
    rsib = reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(parent->ValueAt(rsib_idx)));  // 获取右兄弟页面
    reinterpret_cast<Page *>(rsib)->WLatch();
    if (rsib->GetSize() > rsib->GetMinSize()) {
      if (lsib != nullptr) {  // 尽早释放
        RELEASE_PAGE_W(lsib, false);
      }
      auto elem = rsib->KVPairAt(0);  // 借取右兄弟的最左元素
      rsib->RemovePair(0);
      RELEASE_PAGE_W(rsib, true);  // 尽早释放
      if (cur->GetSize() == 0) {   // 特殊情况：当前页为空，需要更新父页面指针的key
        parent->SetKeyAt(pos, elem.first);
      }
      parent->SetKeyAt(rsib_idx, rsib->KeyAt(0));  // 右兄弟第一个key提到父结点
      cur->InsertPair(cur->GetSize(), elem);       // 新元素插到cur最右侧
      buffer_pool_manager_->UnpinPage(parent->GetPageId(), true);
      ReleaseAllPages(transaction);
      return;
    }
  }
  //* case 2 : 借取失败，需要执行合并
  bool ldirty = false;
  bool rdirty = false;    // 左右页面是否脏
  if (lsib != nullptr) {  //* 2.1 : 合并到左兄弟
    for (int i = lsib->GetSize(), j = 0; j < cur->GetSize(); i++, j++) {
      lsib->SetKVPairAt(i, cur->KVPairAt(j));
    }
    lsib->IncreaseSize(cur->GetSize());
    lsib->SetNextPageId(cur->GetNextPageId());  // 左兄弟继承当前页面的next指针
    // 删除原页面cur（先将所有被删页面前加入到删除队列中，后期一并处理）
    transaction->AddIntoDeletedPageSet(cur->GetPageId());
    parent->RemovePair(pos);  // 删除父页面中指向原页面的键值对
    ldirty = true;
  } else if (rsib != nullptr) {  //* 2.2 : 右兄弟合并到当前点（注意合并关系）
    for (int i = cur->GetSize(), j = 0; j < rsib->GetSize(); i++, j++) {
      cur->SetKVPairAt(i, rsib->KVPairAt(j));
    }
    cur->IncreaseSize(rsib->GetSize());
    cur->SetNextPageId(rsib->GetNextPageId());  // 更新next指针
    parent->RemovePair(rsib_idx);               // 父页面中移除右兄弟的页ID
    RELEASE_PAGE_W(rsib, true);
    buffer_pool_manager_->DeletePage(rsib->GetPageId());  // 删除右兄弟
    rsib = nullptr;
  } else {
    // !理论上讲不会出现左右兄弟同时为空的情况，因为只有根节点会可能只有一个孩子，此种情况在前面已经被特判掉
    return;
  }
  //* 特殊情况：父页面为根页，且只剩一个孩子时更新父页面为合并后的子页面（根页大小下限为2）
  if (parent->IsRootPage() && parent->GetSize() == 1) {
    auto *new_root = lsib != nullptr ? lsib : cur;  // 选取新的根页
    new_root->SetParentPageId(INVALID_PAGE_ID);
    new_root->SetNextPageId(INVALID_PAGE_ID);
    root_page_id_.store(new_root->GetPageId());  // 更新根页id
    UpdateRootPageId(0);
    // 删除父页（此处只是放进了删除队列而还并实际删除，因此后面还需要unpin父页）
    transaction->AddIntoDeletedPageSet(parent->GetPageId());
  } else if (!parent->IsRootPage() && parent->GetSize() < parent->GetMinSize()) {
    // 父页面大小不足，需要向兄弟借取或合并，继续递归调整
    Adjust(parent, transaction);
  }
  buffer_pool_manager_->UnpinPage(parent->GetPageId(), true);
  // 释放申请的页面
  if (lsib != nullptr) {
    RELEASE_PAGE_W(lsib, ldirty);
  }
  if (rsib != nullptr) {
    RELEASE_PAGE_W(rsib, rdirty);
  }
}

// 处理内部页面的重载版本
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::Adjust(InternalPage *cur, Transaction *transaction) {
  // 同上，此处的cur以及获取的parent的写锁一定被持有
  auto *parent = reinterpret_cast<InternalPage *>(buffer_pool_manager_->FetchPage(cur->GetParentPageId()));
  int pos = BinSearchPage(parent, cur->KeyAt(0));  // 父页面中指向当前页面的键值对的下标位置
  int lsib_idx = pos - 1;
  int rsib_idx = pos + 1;
  InternalPage *lsib = nullptr;
  InternalPage *rsib = nullptr;  // 左右兄弟为内部页面
  //* case 1 : 借取
  if (lsib_idx >= 0) {  //* 1.1 : 从左兄弟借
    lsib = reinterpret_cast<InternalPage *>(buffer_pool_manager_->FetchPage(parent->ValueAt(lsib_idx)));
    reinterpret_cast<Page *>(lsib)->WLatch();
    if (lsib->GetSize() > lsib->GetMinSize()) {
      cur->SetKeyAt(0, parent->KeyAt(pos));  // 转移父页的key到当前页首元素（key无效的位置）
      cur->InsertPair(0, lsib->KVPairAt(lsib->GetSize() - 1));  // 插入左兄弟的最右元素到当前页首位置（key无效的位置）
      MODIFY_PARENT(cur->ValueAt(0), cur->GetPageId());         // 修改被移动元素的父页ID
      parent->SetKeyAt(pos, lsib->KeyAt(lsib->GetSize() - 1));  // 左兄弟的key转移到父结点指向当前页的位置
      lsib->RemovePair(lsib->GetSize() - 1);
      RELEASE_PAGE_W(lsib, true);
      buffer_pool_manager_->UnpinPage(parent->GetPageId(), true);
      ReleaseAllPages(transaction);
      return;
    }
  }
  if (rsib_idx < parent->GetSize()) {  //* 1.2 : 从右兄弟借
    rsib = reinterpret_cast<InternalPage *>(buffer_pool_manager_->FetchPage(parent->ValueAt(rsib_idx)));
    reinterpret_cast<Page *>(rsib)->WLatch();
    if (rsib->GetSize() > rsib->GetMinSize()) {
      if (lsib != nullptr) {  // 尽早释放
        RELEASE_PAGE_W(lsib, false);
      }
      // 右兄弟第一个指针结合父页指向右兄弟的key插入到当前页，同时将右兄弟第一个有效key转移到父页指向右兄弟位置
      cur->InsertPair(cur->GetSize(), {parent->KeyAt(rsib_idx), rsib->ValueAt(0)});
      MODIFY_PARENT(cur->ValueAt(cur->GetSize() - 1), cur->GetPageId());
      rsib->RemovePair(0);
      parent->SetKeyAt(rsib_idx, rsib->KeyAt(0));
      RELEASE_PAGE_W(rsib, true);
      buffer_pool_manager_->UnpinPage(parent->GetPageId(), true);
      ReleaseAllPages(transaction);
      return;
    }
  }
  //* case 2 : 借取失败，需要合并
  bool ldirty = false;
  bool rdirty = false;
  if (lsib != nullptr) {  //* 2.1 : 合并到左兄弟
    // 父结点指向当前节点的key填到第一个无效key位置上，而后将cur的所有元素拷贝到lsib上
    cur->SetKeyAt(0, parent->KeyAt(pos));
    page_id_t new_parent_id = lsib->GetPageId();
    for (int i = lsib->GetSize(), j = 0; j < cur->GetSize(); i++, j++) {
      lsib->SetKVPairAt(i, cur->KVPairAt(j));
      MODIFY_PARENT(cur->ValueAt(j), new_parent_id);  // 修改被移动元素的父页ID
    }
    lsib->IncreaseSize(cur->GetSize());
    ldirty = true;
  } else if (rsib != nullptr) {  //* 2.2 : 合并到右兄弟（注意此时的合并关系与调整叶结点时正好相反）
    rsib->SetKeyAt(0, parent->KeyAt(rsib_idx));
    // !由于当前页面所有元素都会被移动到右页面，因此将父页留下来的指向右兄弟的key更新为指向当前页面的key
    parent->SetKeyAt(rsib_idx, parent->KeyAt(pos));
    auto cur_sz = cur->GetSize();  // 当前页面大小
    for (int i = rsib->GetSize() - 1; cur_sz > 0 && i >= 0; i--) {
      rsib->SetKVPairAt(i + cur_sz, rsib->KVPairAt(i));  // 将右兄弟元素右移以腾出空间
    }
    page_id_t new_parent_id = rsib->GetPageId();
    for (int i = 0; i < cur_sz; i++) {
      rsib->SetKVPairAt(i, cur->KVPairAt(i));
      MODIFY_PARENT(cur->ValueAt(i), new_parent_id);  // 修改被移动元素的父页ID
    }
    rsib->IncreaseSize(cur_sz);
    rdirty = true;
  } else {
    return;
  }
  transaction->AddIntoDeletedPageSet(cur->GetPageId());  // 删除当前页
  parent->RemovePair(pos);
  if (parent->IsRootPage() && parent->GetSize() == 1) {  // 父页为根且只剩一个元素
    auto *new_root = lsib != nullptr ? lsib : rsib;      // 选取新的根页
    new_root->SetParentPageId(INVALID_PAGE_ID);
    root_page_id_.store(new_root->GetPageId());
    UpdateRootPageId(0);
    ReleaseAllPages(transaction);  // 根变动完成，提前释放所有锁
    // 删除父页
    transaction->AddIntoDeletedPageSet(parent->GetPageId());
  } else if (!parent->IsRootPage() && parent->GetSize() < parent->GetMinSize()) {
    Adjust(parent, transaction);  // 父页面大小不足，需要向兄弟借取或合并
  }
  buffer_pool_manager_->UnpinPage(parent->GetPageId(), true);
  if (lsib != nullptr) {
    RELEASE_PAGE_W(lsib, ldirty);
  }
  if (rsib != nullptr) {
    RELEASE_PAGE_W(rsib, rdirty);
  }
}

/*
 * Delete key & value pair associated with input key
 * If current tree is empty, return immdiately.
 * If not, User needs to first find the right leaf page as deletion target, then
 * delete entry from leaf page. Remember to deal with redistribute or merge if
 * necessary.
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::Remove(const KeyType &key, Transaction *transaction) {
  if (IsEmpty()) {  // 空树直接返回
    return;
  }
  // 注：此时持有着leaf的锁
  auto *leaf = FindLeafPage(key, transaction, AccessMode::REMOVE);
  int idx = BinSearchPage(leaf, key);                        // 找到待删除元素
  if (idx < 0 || comparator_(leaf->KeyAt(idx), key) != 0) {  // key不存在
    ReleaseAllPages(transaction);
    RELEASE_PAGE_W(leaf, false);
    return;
  }
  leaf->RemovePair(idx);         // 删除目标元素
  if (leaf->IsRootPage()) {      // 特判根页面的情况
    if (leaf->GetSize() == 0) {  // 树已被删空，更新根页id并删除先前根页面
      root_page_id_.store(INVALID_PAGE_ID);
      UpdateRootPageId(0);
      begin_page_id_ = INVALID_PAGE_ID;
      root_latch_.unlock();
      RELEASE_PAGE_W(leaf, false);  // 即将被删除的页不必在意脏标识
      buffer_pool_manager_->DeletePage(leaf->GetPageId());
    } else {
      RELEASE_PAGE_W(leaf, true);
    }
    return;
  }
  /** 不满足大小限制，需要调整叶结点 (从兄弟结点借取键值对或与兄弟结点合并) */
  if (leaf->GetSize() < leaf->GetMinSize()) {
    Adjust(leaf, transaction);
  }
  ReleaseAllPages(transaction);
  RELEASE_PAGE_W(leaf, true);
  if (transaction->GetDeletedPageSet()->count(leaf->GetPageId()) != 0) {
    buffer_pool_manager_->DeletePage(leaf->GetPageId());  // 删除当前页
  }
  transaction->GetDeletedPageSet()->clear();  // 清空删除队列
}

/*****************************************************************************
 * INDEX ITERATOR
 *****************************************************************************/
/*
 * Input parameter is void, find the leaftmost leaf page first, then construct
 * index iterator
 * @return : index iterator
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Begin() -> INDEXITERATOR_TYPE {
  // 找到当前树中最左侧页面
  if (IsEmpty()) {
    return void_iterator_;
  }
  // B+树叶结点统一向右分裂向左合并的特性使得空树时创建的根页会恒为迭代器的起始叶，因此可以用元数据记录这个页面的ID，需要时直接获取即可
  auto *begin_page = reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(begin_page_id_));
  return INDEXITERATOR_TYPE(begin_page, 0, buffer_pool_manager_);
}

/*
 * Input parameter is low key, find the leaf page that contains the input key
 * first, then construct index iterator
 * @return : index iterator
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Begin(const KeyType &key) -> INDEXITERATOR_TYPE {
  // 找到当前树中key所在的叶页面
  if (IsEmpty()) {
    return void_iterator_;
  }
  auto *leaf = reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(root_page_id_.load()));
  while (!leaf->IsLeafPage()) {
    auto *inter = reinterpret_cast<InternalPage *>(leaf);  // 转换成内部页面类型
    int idx = BinSearchPage(inter, key);
    leaf =
        reinterpret_cast<LeafPage *>(buffer_pool_manager_->FetchPage(inter->ValueAt(idx)));  // 继续向下查找最左侧元素
    buffer_pool_manager_->UnpinPage(inter->GetPageId(), false);
  }
  int idx = BinSearchPage(leaf, key);
  if (idx < 0 || comparator_(leaf->KeyAt(idx), key) != 0) {  // key不存在
    buffer_pool_manager_->UnpinPage(leaf->GetPageId(), false);
    return void_iterator_;
  }
  return INDEXITERATOR_TYPE(leaf, idx, buffer_pool_manager_);
}

/*
 * Input parameter is void, construct an index iterator representing the end
 * of the key/value pair in the leaf node
 * @return : index iterator
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::End() -> INDEXITERATOR_TYPE { return void_iterator_; }

/**
 * @return Page id of the root of this tree
 */
INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::GetRootPageId() -> page_id_t { return root_page_id_.load(); }

/*****************************************************************************
 * UTILITIES AND DEBUG
 *****************************************************************************/
/*
 * Update/Insert root page id in header page(where page_id = 0, header_page is
 * defined under include/page/header_page.h)
 * Call this method everytime root page id is changed.
 * @parameter: insert_record      defualt value is false. When set to true,
 * insert a record <index_name, root_page_id> into header page instead of
 * updating it.
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::UpdateRootPageId(int insert_record) {
  auto *header_page = static_cast<HeaderPage *>(buffer_pool_manager_->FetchPage(HEADER_PAGE_ID));
  if (insert_record != 0) {
    // create a new record<index_name + root_page_id> in header_page
    header_page->InsertRecord(index_name_, root_page_id_.load());
  } else {
    // update root_page_id in header_page
    header_page->UpdateRecord(index_name_, root_page_id_.load());
  }
  buffer_pool_manager_->UnpinPage(HEADER_PAGE_ID, true);
}

/*
 * This method is used for test only
 * Read data from file and insert one by one
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::InsertFromFile(const std::string &file_name, Transaction *transaction) {
  int64_t key;
  std::ifstream input(file_name);
  while (input) {
    input >> key;

    KeyType index_key;
    index_key.SetFromInteger(key);
    RID rid(key);
    Insert(index_key, rid, transaction);
  }
}
/*
 * This method is used for test only
 * Read data from file and remove one by one
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::RemoveFromFile(const std::string &file_name, Transaction *transaction) {
  int64_t key;
  std::ifstream input(file_name);
  while (input) {
    input >> key;
    KeyType index_key;
    index_key.SetFromInteger(key);
    Remove(index_key, transaction);
  }
}

/**
 * This method is used for debug only, You don't need to modify
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::Draw(BufferPoolManager *bpm, const std::string &outf) {
  if (IsEmpty()) {
    LOG_WARN("Draw an empty tree");
    return;
  }
  std::ofstream out(outf);
  out << "digraph G {" << std::endl;
  ToGraph(reinterpret_cast<BPlusTreePage *>(bpm->FetchPage(root_page_id_.load())->GetData()), bpm, out);
  out << "}" << std::endl;
  out.flush();
  out.close();
}

/**
 * This method is used for debug only, You don't need to modify
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::Print(BufferPoolManager *bpm) {
  if (IsEmpty()) {
    LOG_WARN("Print an empty tree");
    return;
  }
  ToString(reinterpret_cast<BPlusTreePage *>(bpm->FetchPage(root_page_id_.load())->GetData()), bpm);
}

/**
 * This method is used for debug only, You don't need to modify
 * @tparam KeyType
 * @tparam ValueType
 * @tparam KeyComparator
 * @param page
 * @param bpm
 * @param out
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::ToGraph(BPlusTreePage *page, BufferPoolManager *bpm, std::ofstream &out) const {
  std::string leaf_prefix("LEAF_");
  std::string internal_prefix("INT_");
  if (page->IsLeafPage()) {
    auto *leaf = reinterpret_cast<LeafPage *>(page);
    // Print node name
    out << leaf_prefix << leaf->GetPageId();
    // Print node properties
    out << "[shape=plain color=green ";
    // Print data of the node
    out << "label=<<TABLE BORDER=\"0\" CELLBORDER=\"1\" CELLSPACING=\"0\" CELLPADDING=\"4\">\n";
    // Print data
    out << "<TR><TD COLSPAN=\"" << leaf->GetSize() << "\">P=" << leaf->GetPageId() << "</TD></TR>\n";
    out << "<TR><TD COLSPAN=\"" << leaf->GetSize() << "\">"
        << "max_size=" << leaf->GetMaxSize() << ",min_size=" << leaf->GetMinSize() << ",size=" << leaf->GetSize()
        << "</TD></TR>\n";
    out << "<TR>";
    for (int i = 0; i < leaf->GetSize(); i++) {
      out << "<TD>" << leaf->KeyAt(i) << "</TD>\n";
    }
    out << "</TR>";
    // Print table end
    out << "</TABLE>>];\n";
    // Print Leaf node link if there is a next page
    if (leaf->GetNextPageId() != INVALID_PAGE_ID) {
      out << leaf_prefix << leaf->GetPageId() << " -> " << leaf_prefix << leaf->GetNextPageId() << ";\n";
      out << "{rank=same " << leaf_prefix << leaf->GetPageId() << " " << leaf_prefix << leaf->GetNextPageId() << "};\n";
    }

    // Print parent links if there is a parent
    if (leaf->GetParentPageId() != INVALID_PAGE_ID) {
      out << internal_prefix << leaf->GetParentPageId() << ":p" << leaf->GetPageId() << " -> " << leaf_prefix
          << leaf->GetPageId() << ";\n";
    }
  } else {
    auto *inner = reinterpret_cast<InternalPage *>(page);
    // Print node name
    out << internal_prefix << inner->GetPageId();
    // Print node properties
    out << "[shape=plain color=pink ";  // why not?
    // Print data of the node
    out << "label=<<TABLE BORDER=\"0\" CELLBORDER=\"1\" CELLSPACING=\"0\" CELLPADDING=\"4\">\n";
    // Print data
    out << "<TR><TD COLSPAN=\"" << inner->GetSize() << "\">P=" << inner->GetPageId() << "</TD></TR>\n";
    out << "<TR><TD COLSPAN=\"" << inner->GetSize() << "\">"
        << "max_size=" << inner->GetMaxSize() << ",min_size=" << inner->GetMinSize() << ",size=" << inner->GetSize()
        << "</TD></TR>\n";
    out << "<TR>";
    for (int i = 0; i < inner->GetSize(); i++) {
      out << "<TD PORT=\"p" << inner->ValueAt(i) << "\">";
      if (i > 0) {
        out << inner->KeyAt(i);
      } else {
        out << " ";
      }
      out << "</TD>\n";
    }
    out << "</TR>";
    // Print table end
    out << "</TABLE>>];\n";
    // Print Parent link
    if (inner->GetParentPageId() != INVALID_PAGE_ID) {
      out << internal_prefix << inner->GetParentPageId() << ":p" << inner->GetPageId() << " -> " << internal_prefix
          << inner->GetPageId() << ";\n";
    }
    // Print leaves
    for (int i = 0; i < inner->GetSize(); i++) {
      auto child_page = reinterpret_cast<BPlusTreePage *>(bpm->FetchPage(inner->ValueAt(i))->GetData());
      ToGraph(child_page, bpm, out);
      if (i > 0) {
        auto sibling_page = reinterpret_cast<BPlusTreePage *>(bpm->FetchPage(inner->ValueAt(i - 1))->GetData());
        if (!sibling_page->IsLeafPage() && !child_page->IsLeafPage()) {
          out << "{rank=same " << internal_prefix << sibling_page->GetPageId() << " " << internal_prefix
              << child_page->GetPageId() << "};\n";
        }
        bpm->UnpinPage(sibling_page->GetPageId(), false);
      }
    }
  }
  bpm->UnpinPage(page->GetPageId(), false);
}

/**
 * This function is for debug only, you don't need to modify
 * @tparam KeyType
 * @tparam ValueType
 * @tparam KeyComparator
 * @param page
 * @param bpm
 */
INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::ToString(BPlusTreePage *page, BufferPoolManager *bpm) const {
  if (page->IsLeafPage()) {
    auto *leaf = reinterpret_cast<LeafPage *>(page);
    std::cout << "Leaf Page: " << leaf->GetPageId() << " parent: " << leaf->GetParentPageId()
              << " next: " << leaf->GetNextPageId() << std::endl;
    for (int i = 0; i < leaf->GetSize(); i++) {
      std::cout << leaf->KeyAt(i) << ",";
    }
    std::cout << std::endl;
    std::cout << std::endl;
  } else {
    auto *internal = reinterpret_cast<InternalPage *>(page);
    std::cout << "Internal Page: " << internal->GetPageId() << " parent: " << internal->GetParentPageId() << std::endl;
    for (int i = 0; i < internal->GetSize(); i++) {
      std::cout << internal->KeyAt(i) << ": " << internal->ValueAt(i) << ",";
    }
    std::cout << std::endl;
    std::cout << std::endl;
    for (int i = 0; i < internal->GetSize(); i++) {
      ToString(reinterpret_cast<BPlusTreePage *>(bpm->FetchPage(internal->ValueAt(i))->GetData()), bpm);
    }
  }
  bpm->UnpinPage(page->GetPageId(), false);
}

template class BPlusTree<GenericKey<4>, RID, GenericComparator<4>>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>>;
template class BPlusTree<GenericKey<16>, RID, GenericComparator<16>>;
template class BPlusTree<GenericKey<32>, RID, GenericComparator<32>>;
template class BPlusTree<GenericKey<64>, RID, GenericComparator<64>>;

}  // namespace bustub
