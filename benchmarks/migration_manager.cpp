#include "transactional_ycsb.h"
#include "stable_clock.h"
#include "migration_manager.h"
#include "rebalance_workload.h"
#include "msg_thread.h"

#include <algorithm>

#include "manager.h"
#include "message.h"
#include "msg_queue.h"
#include "query.h"
#include "tpcc.h"
#include "tpcc_query.h"
#include "tpcc_helper.h"
#include "txn.h"
#include "runtime_monitor.h"
#include "request_trace.h"
#include "work_queue.h"
#include "row.h"
#include "row_mvcc2pl.h"
#include "migration_index_hash.h"

namespace {

const std::vector<const char *> kMigrationIndexes = transactional_ycsb::enabled() ? std::vector<const char *>{"USER_IDX"} : std::vector<const char *>{"WAREHOUSE_IDX", "DISTRICT_IDX", "CUSTOMER_ID_IDX", "STOCK_IDX"};

const std::vector<const char *> kTrackedTables = transactional_ycsb::enabled() ? std::vector<const char *>{"USERTABLE"} : std::vector<const char *>{"WAREHOUSE", "DISTRICT", "CUSTOMER", "STOCK"};

double to_seconds(uint64_t duration) {
  return static_cast<double>(duration) / BILLION;
}

}  // namespace

void MigrationContext::reset() {
  active = false;
  migration_id = 0;
  src_node = -1;
  dst_node = -1;
  part_id = -1;
  stage = SNAPSHOT_TRANS;
  block_new_transactions = false;
  snapshot_complete = false;
  handoff_requested = handoff_triggered = false;
  cutover_complete = false;
  snapshot_ts = 0;
  snapshot_rows = 0;
  next_lsn = 1;
  acked_lsn = 0;
  active_txn_cnt = 0;
  cutover_pending_txn_cnt = 0;
  txn_migration_success_cnt = 0;
  txn_migration_fail_cnt = 0;
  migration_begin_ts = 0;
  snapshot_begin_ts = 0;
  snapshot_end_ts = 0;
  async_begin_ts = 0;
  cutover_begin_ts = 0;
  cutover_end_ts = 0;
  cutover_tracked_txns.clear();
}

MigrationManager::MigrationManager() : _wl(NULL) {
  pthread_mutex_init(&_mtx, NULL);
  _ctx.reset();
}

void MigrationManager::init(Workload * wl) {
  _wl = wl;
  _part_owner.assign(g_part_cnt, 0);
  for (uint64_t part_id = 0; part_id < g_part_cnt; ++part_id) {
    _part_owner[part_id] = static_owner(part_id);
  }
}

uint64_t MigrationManager::static_owner(uint64_t part_id) const {
  return tpcc_initial_part_owner(part_id);
}

uint64_t MigrationManager::get_part_owner(uint64_t part_id) const {
  if (part_id >= _part_owner.size()) {
    return static_owner(part_id);
  }
  return _part_owner[part_id];
}

void MigrationManager::install_route(uint64_t part_id, uint64_t owner) {
  pthread_mutex_lock(&_mtx);
  if (part_id < _part_owner.size()) {
    _part_owner[part_id] = owner;
  }
  pthread_mutex_unlock(&_mtx);
}

bool MigrationManager::query_touches_part(BaseQuery * query,
                                          uint64_t part_id) const {
  if (!query) {
    return false;
  }
  for (uint64_t idx = 0; idx < query->partitions.size(); ++idx) {
    if (query->partitions[idx] == part_id) {
      return true;
    }
  }
  return false;
}

bool MigrationManager::row_belongs_to_part(const string & table_name,
                                           uint64_t row_key,
                                           uint64_t part_id) const {
  if (table_name=="USERTABLE") return (row_key >> 32)==part_id;
  uint64_t warehouse_id = 0;
  if (table_name == "WAREHOUSE") {
    warehouse_id = row_key;
  } else if (table_name == "DISTRICT") {
    warehouse_id = w_from_distKey(row_key);
  } else if (table_name == "CUSTOMER") {
    warehouse_id = w_from_custKey(row_key);
  } else if (table_name == "STOCK") {
    warehouse_id = w_from_stockKey(row_key);
  } else {
    return false;
  }
  return wh_to_part(warehouse_id) == part_id;
}

void MigrationManager::collect_cutover_txns(std::vector<uint64_t> & granted_txns,
                                            std::vector<uint64_t> & waiting_txns) const {
  std::unordered_set<uint64_t> seen_granted;
  std::unordered_set<uint64_t> seen_waiting;
  const uint64_t part_id = _ctx.part_id;

  for (size_t table_idx = 0; table_idx < kTrackedTables.size();
       ++table_idx) {
    std::vector<LockQueueSnapshot> snapshots;
    glob_manager.lock_manager.collect_lock_queue_snapshot(kTrackedTables[table_idx],
                                                          snapshots);
    std::sort(snapshots.begin(), snapshots.end(),
              [](const LockQueueSnapshot & lhs, const LockQueueSnapshot & rhs) {
                return lhs.row_key < rhs.row_key;
              });
    for (const LockQueueSnapshot & snapshot : snapshots) {
      if (!row_belongs_to_part(kTrackedTables[table_idx], snapshot.row_key,
                               part_id)) {
        continue;
      }
      for (const LockQueueEntrySnapshot & entry : snapshot.entries) {
        if (entry.granted) {
          if (seen_granted.insert(entry.txn_id).second) {
            granted_txns.push_back(entry.txn_id);
          }
          continue;
        }
        // A transaction can hold one row while waiting on another. It still
        // needs immediate capture; a moved holder cannot wake it at the source.
        if (seen_waiting.insert(entry.txn_id).second) {
          waiting_txns.push_back(entry.txn_id);
        }
      }
    }
  }
  granted_txns.erase(std::remove_if(granted_txns.begin(),granted_txns.end(),
      [&](uint64_t id){return seen_waiting.count(id)!=0;}),granted_txns.end());
}

bool MigrationManager::register_txn(TxnManager * txn) {
  pthread_mutex_lock(&_mtx);
  // Remote requests can revisit the same participant; registration is idempotent.
  if (_registered_txns.count(txn)) {
    pthread_mutex_unlock(&_mtx);
    return true;
  }
  txn->migration_registered = false;
  txn->migration_part = -1;
  const bool touches_part = _ctx.active && query_touches_part(txn->query, _ctx.part_id);
  const bool on_source = _ctx.active && (int)g_node_id == _ctx.src_node;
  auto * q = static_cast<TPCCQuery *>(txn->query);
  bool early_candidate = !txn->relay_target && touches_part && (int)g_node_id == _ctx.dst_node && _early_admission &&
      !_ctx.cutover_complete && q->txn_type == TPCC_PAYMENT && q->partitions.size() == 1 &&
      wh_to_part(q->w_id) == wh_to_part(q->c_w_id);
  bool local_squall = touches_part && on_source && squall_mode() && IS_LOCAL(txn->get_txn_id()) && txn->client_startts &&
                      _squall_local_request.load() == txn->client_startts;
  bool squall_retry = touches_part && on_source && squall_mode() && IS_LOCAL(txn->get_txn_id()) &&
                      txn->get_abort_cnt() && !local_squall && _part_owner[_ctx.part_id] == (uint64_t)_ctx.dst_node;
  if (local_squall) static_cast<TPCCTxnManager *>(txn)->set_fixed_remote_node(g_node_id);
  if (touches_part && ((_ctx.block_new_transactions && on_source && !local_squall && !squall_retry) ||
      ((int)g_node_id == _ctx.dst_node && !_ctx.cutover_complete && !txn->relay_target && !early_candidate))) {
    pthread_mutex_unlock(&_mtx);
    return false;
  }
  if (early_candidate && !remus_mode() && !squall_mode()) { txn->relay_logical_snapshot=txn->get_snapshot_timestamp(); txn->relay_destination = true; txn->relay_read_snapshot = _early_snapshot; txn->relay_admission_ns = get_sys_clock(); }
  std::vector<uint64_t> parts;
  for (uint64_t i = 0; i < txn->query->partitions.size(); ++i)
    parts.push_back(txn->query->partitions[i]);
  _registered_txns[txn] = parts;
  if (touches_part && on_source && !squall_retry) {
    txn->migration_registered = true;
    txn->migration_part = _ctx.part_id;
    ++_ctx.active_txn_cnt;
  }
  pthread_mutex_unlock(&_mtx);
  return true;
}

bool MigrationManager::register_row_access(TxnManager * txn, row_t * row) {
  pthread_mutex_lock(&_mtx);
  const uint64_t part = row->get_part_id();
  if (_ctx.migration_id && part == (uint64_t)_ctx.part_id) {
    const bool source = (int)g_node_id == _ctx.src_node;
    if ((source && _ctx.cutover_complete) ||
        (source && _ctx.block_new_transactions && !txn->migration_registered) ||
        (!source && _ctx.active && !_ctx.cutover_complete && !txn->relay_target && !txn->relay_destination && !(_early_admission && (remus_mode() || squall_mode())))) {
      if (getenv("RELAY_OPERATION_TRACE"))
        printf("RELAY_ACCESS_DENIED txn=%lu snapshot=%lu part=%lu node=%u source=%u active=%u cutover=%u\n",
               txn->get_txn_id(),txn->get_timestamp(),part,g_node_id,source,_ctx.active,_ctx.cutover_complete);
      pthread_mutex_unlock(&_mtx);
      return false;
    }
    if (source && _ctx.active && !txn->migration_registered) {
      txn->migration_registered = true;
      txn->migration_part = part;
      ++_ctx.active_txn_cnt;
    }
  }
  auto & parts = _registered_txns[txn];
  if (std::find(parts.begin(), parts.end(), part) == parts.end()) parts.push_back(part);
  pthread_mutex_unlock(&_mtx);
  return true;
}

void MigrationManager::unregister_txn(TxnManager * txn, bool committed) {
  if (!txn) return;
  if (squall_mode() && (int)g_node_id == _ctx.dst_node) {
    std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
    if (_partition_holder == std::make_pair(txn->get_txn_id(), txn->get_timestamp())) {
      _partition_holder = {UINT64_MAX, UINT64_MAX};
      for (auto * wake : _partition_waiters) work_queue.enqueue(txn->get_thd_id(), wake, false);
      _partition_waiters.clear();
      _pull_query_progress = true;
    }
  }
  if (squall_mode() && (int)g_node_id == _ctx.src_node && txn->client_startts && IS_LOCAL(txn->get_txn_id())) {
    uint64_t request = txn->client_startts;
    if (_squall_local_request.compare_exchange_strong(request, 0)) {
      printf("SQUALL_QUERY local_end request=%lu txn=%lu snapshot=%lu committed=%u node=%u time_ns=%lu\n",
             request, txn->get_txn_id(), txn->get_timestamp(), committed, g_node_id, get_sys_clock());
    }
  }
  bool should_finish = false;
  pthread_mutex_lock(&_mtx);
  _registered_txns.erase(txn);
  if (!txn->migration_registered) {
    pthread_mutex_unlock(&_mtx);
    return;
  }
  if (_ctx.active && txn->migration_part == _ctx.part_id) {
    if (_ctx.active_txn_cnt > 0) {
      --_ctx.active_txn_cnt;
    }
    if (_ctx.block_new_transactions) {
      _ctx.cutover_tracked_txns.erase(txn->get_txn_id());
      if (_ctx.cutover_pending_txn_cnt > 0) {
        --_ctx.cutover_pending_txn_cnt;
      }
      if (committed) {
        ++_ctx.txn_migration_success_cnt;
      } else {
        ++_ctx.txn_migration_fail_cnt;
      }
      should_finish = true;
    }
  }
  txn->migration_registered = false;
  txn->migration_part = -1;
  pthread_mutex_unlock(&_mtx);

  debug_log_cutover_event(committed ? "unregister-commit" : "unregister-abort", txn);

  if (should_finish) {
    maybe_finish_cutover(txn->get_thd_id());
  }
}

bool MigrationManager::should_track_txn(const TxnManager * txn) const {
  return txn && _ctx.active && (int)g_node_id == _ctx.src_node;
}

void MigrationManager::capture_commit(uint64_t thd_id, TxnManager * txn) {
  if (squall_mode() || (remus_mode() && txn->remus_shadow_validated)) return;
  pthread_mutex_lock(&_mtx);
  if (_ctx.cutover_complete && (int)g_node_id == _ctx.src_node) {
    for (uint64_t i = 0; i < txn->txn->accesses.size(); ++i) {
      Access * access = txn->txn->accesses[i];
      if (access->type == WR && access->orig_row &&
          (int)access->orig_row->get_part_id() == _ctx.part_id) {
        fprintf(stderr, "MIGRATION_INVARIANT_FAILED source_write_after_cutover txn=%lu\n",
                txn->get_txn_id());
        abort();
      }
    }
  }
  if (!should_track_txn(txn)) {
    pthread_mutex_unlock(&_mtx);
    return;
  }
  const uint64_t migration_id = _ctx.migration_id;
  const int dst_node = _ctx.dst_node;
  const int part_id = _ctx.part_id;
  if (getenv("RELAY_FAULT") && std::string(getenv("RELAY_FAULT")) == "omit_snapshot_commits" &&
      _ctx.stage == SNAPSHOT_TRANS) {
    printf("FAULT_INJECTED omit_snapshot_commits txn=%lu\n", txn->get_txn_id());
    pthread_mutex_unlock(&_mtx);
    return;
  }
  pthread_mutex_unlock(&_mtx);

  // 当前原型的增量同步不是读取 logger 文件后重放，而是直接把提交写集
  // 序列化为逻辑增量记录发送到目标节点，由目标节点按行 apply。
  for (uint64_t rid = 0; rid < txn->txn->accesses.size(); ++rid) {
    Access * access = txn->txn->accesses[rid];
    if (access->type != WR || !access->orig_row || !access->data) {
      continue;
    }
    if ((int)access->orig_row->get_part_id() != part_id) {
      continue;
    }
    if (access->data->get_tuple_size() > MIGRATION_BUFFER_SIZE) {
      continue;
    }

    LiveMigrationMessage * msg =
        (LiveMigrationMessage *)Message::create_message(MIGRATION_MSG);
    msg->migration_id = migration_id;
    msg->command = MIGRATION_CMD_LOG_ROW;
    msg->live_migration_stage = ASYNC_LOGS;
    msg->migration_src_id = g_node_id;
    msg->migration_dest_id = dst_node;
    msg->part_id = part_id;
    msg->row_key = access->orig_row->get_primary_key();
    msg->version_ts = txn->get_commit_timestamp();
    msg->payload_size = access->data->get_tuple_size();
    msg->finish = 0;
    strncpy(msg->table_index_name, access->orig_row->get_table_name(),
            TABLE_NAME_SIZE - 1);
    msg->table_index_name[TABLE_NAME_SIZE - 1] = '\0';
    memset(msg->row_data, 0, MIGRATION_BUFFER_SIZE);

    pthread_mutex_lock(&_mtx);
    msg->lsn = _ctx.next_lsn++;
    pthread_mutex_unlock(&_mtx);

    memcpy(msg->row_data, access->data->get_data(), msg->payload_size);
    runtime_monitor.note_log_row_sent(msg->lsn);
    msg_queue.enqueue(thd_id, msg, dst_node);
  }
}

TPCCWorkload * MigrationManager::tpcc_wl() const {
  return dynamic_cast<TPCCWorkload *>(_wl);
}

void MigrationManager::send_barrier(uint64_t thd_id) {
  pthread_mutex_lock(&_mtx);
  if (!_ctx.active || (int)g_node_id != _ctx.src_node ||
      _ctx.stage == SNAPSHOT_TRANS) {
    pthread_mutex_unlock(&_mtx);
    return;
  }
  const uint64_t migration_id = _ctx.migration_id;
  const int dst_node = _ctx.dst_node;
  const int part_id = _ctx.part_id;
  const uint64_t barrier_lsn = (_ctx.next_lsn == 0) ? 0 : (_ctx.next_lsn - 1);
  pthread_mutex_unlock(&_mtx);

  LiveMigrationMessage * barrier =
      (LiveMigrationMessage *)Message::create_message(MIGRATION_MSG);
  barrier->migration_id = migration_id;
  barrier->command = MIGRATION_CMD_BARRIER;
  barrier->live_migration_stage = ASYNC_LOGS;
  barrier->migration_src_id = g_node_id;
  barrier->migration_dest_id = dst_node;
  barrier->part_id = part_id;
  barrier->finish = 1;
  barrier->lsn = barrier_lsn;
  barrier->row_key = 0;
  barrier->payload_size = 0;
  memset(barrier->table_index_name, 0, TABLE_NAME_SIZE);
  memset(barrier->row_data, 0, MIGRATION_BUFFER_SIZE);
  msg_queue.enqueue(thd_id, barrier, dst_node);
}

void MigrationManager::begin_migration(uint64_t thd_id, uint64_t migration_id,
                                       int src_node, int dst_node, int part_id) {
  {
  std::lock_guard<std::recursive_mutex> visibility(glob_manager.visibility_mutex);
  pthread_mutex_lock(&_mtx);
  _ctx.reset();
  _ctx.active = true;
  _early_admission = false; _early_snapshot = 0;
  _ctx.migration_id = migration_id;
  _ctx.src_node = src_node;
  _ctx.dst_node = dst_node;
  _ctx.part_id = part_id;
  _ctx.stage = SNAPSHOT_TRANS;
  _ctx.next_lsn = 1;
  _ctx.migration_begin_ts = get_sys_clock();
  _ctx.snapshot_begin_ts = _ctx.migration_begin_ts;
  _ctx.snapshot_ts = stable_clock::enabled() ? stable_clock::allocated() : glob_manager.get_ts(thd_id);
  if ((int)g_node_id == src_node) {
    for (const auto & entry : _registered_txns) {
      if (std::find(entry.second.begin(), entry.second.end(), part_id) != entry.second.end()) {
        entry.first->migration_registered = true;
        entry.first->migration_part = part_id;
        ++_ctx.active_txn_cnt;
      }
    }
  }
  pthread_mutex_unlock(&_mtx);
  }

  runtime_monitor.begin_migration(migration_id, src_node, dst_node, part_id,
                                  _ctx.migration_begin_ts);

  if ((int)g_node_id != src_node) {
    return;
  }

  printf("[迁移阶段] 开始迁移 迁移ID=%lu 分区=%d 源节点=%d 目标节点=%d 开始时间=%.3fs\n",
         migration_id, part_id, src_node, dst_node,
         simulation->seconds_from_start(_ctx.migration_begin_ts));
  request_trace::migration_event("migration_begin", part_id, _ctx.migration_begin_ts);
  if (squall_mode()) {
    pthread_mutex_lock(&_mtx);
    _ctx.stage=ASYNC_LOGS;
    pthread_mutex_unlock(&_mtx);
    // The initialization transaction waits for the affected source partition.
    // No data is copied while this initialization lock is being acquired.
    begin_cutover(thd_id);
    return;
  }
  ship_snapshot(thd_id);

  LiveMigrationMessage * done =
      (LiveMigrationMessage *)Message::create_message(MIGRATION_MSG);
  done->migration_id = migration_id;
  done->command = MIGRATION_CMD_SNAPSHOT_DONE;
  done->live_migration_stage = SNAPSHOT_TRANS;
  done->migration_src_id = src_node;
  done->migration_dest_id = dst_node;
  done->part_id = part_id;
  done->finish = 1;
  done->lsn = 0;
  done->row_key = _ctx.snapshot_rows;
  done->payload_size = 0;
  memset(done->table_index_name, 0, TABLE_NAME_SIZE);
  memset(done->row_data, 0, MIGRATION_BUFFER_SIZE);
  msg_queue.enqueue(thd_id, done, dst_node);
}

void MigrationManager::ship_snapshot(uint64_t thd_id) {
  TPCCWorkload * wl = tpcc_wl();
  if (!wl) {
    return;
  }

  pthread_mutex_lock(&_mtx);
  const int dst_node = _ctx.dst_node;
  const int part_id = _ctx.part_id;
  const uint64_t migration_id = _ctx.migration_id;
  pthread_mutex_unlock(&_mtx);

  runtime_monitor.update_stage(SNAPSHOT_TRANS, get_sys_clock());
  printf("[迁移阶段] 开始快照传输 迁移ID=%lu 分区=%d 目标节点=%d 开始时间=%.3fs\n",
         migration_id, part_id, dst_node, simulation->seconds_from_start(get_sys_clock()));
  for (size_t idx = 0; idx < kMigrationIndexes.size();
       ++idx) {
    wl->transportSnapshot(thd_id, const_cast<char *>(kMigrationIndexes[idx]),
                         dst_node, part_id);
  }
}

void MigrationManager::apply_snapshot_row(SnapshotMessage * msg) {
  std::lock_guard<std::mutex> guard(_receive_mutex);
  if (!tpcc_wl() || !msg->payload_size) return;
  if (_received_migration && _received_migration != msg->migration_id) return;
  _received_migration = msg->migration_id;
  _receive_part = msg->part_id;
  auto key = std::make_tuple(std::string(msg->table_index_name), msg->row_key, msg->version_ts);
  if (_snapshot_keys.insert(key).second) {
    if (squall_mode()) {
      squall_note_row(msg);
      return;
    }
    tpcc_wl()->apply_migrated_row(msg->table_index_name, msg->row_key, msg->part_id,
                                 msg->snapshot_buffer, msg->payload_size, msg->version_ts);
    runtime_monitor.note_snapshot_row_applied();
  }
  if (!squall_mode()) receive_progress(0);
}

void MigrationManager::apply_log_row(LiveMigrationMessage * msg) {
  std::lock_guard<std::mutex> guard(_receive_mutex);
  if (!tpcc_wl() || !msg->payload_size) return;
  if (_received_migration && _received_migration != msg->migration_id) return;
  _received_migration = msg->migration_id;
  _receive_source = msg->migration_src_id;
  _receive_part = msg->part_id;
  if (msg->lsn > _applied_lsn) {
    ReceivedRow row{msg->part_id, std::string(msg->table_index_name), msg->row_key, msg->version_ts,
                    std::string(msg->row_data, msg->payload_size)};
    if (getenv("RELAY_FAULT") && std::string(getenv("RELAY_FAULT")) == "reorder_logs" &&
        msg->lsn == 1 && !_pending_logs.count(2) && _applied_lsn == 0) {
      _held_logs.emplace(1, std::move(row));
      printf("FAULT_INJECTED reorder_logs hold_lsn=1\n");
      return;
    }
    if (getenv("RELAY_FAULT") && std::string(getenv("RELAY_FAULT")) == "reorder_logs" &&
        msg->lsn == 1 && _pending_logs.count(2)) {
      printf("FAULT_INJECTED reorder_logs observed_order=2,1\n");
    }
    _pending_logs.emplace(msg->lsn, std::move(row));
    if (msg->lsn == 2 && _held_logs.count(1)) {
      _pending_logs.emplace(1, std::move(_held_logs.at(1)));
      _held_logs.erase(1);
      printf("FAULT_INJECTED reorder_logs release_order=2,1\n");
    }
  }
  if (!squall_mode()) receive_progress(0);
}

void MigrationManager::send_receive_ack(uint64_t thd_id, migration_stage stage,
                                         bool finish) {
  auto * ack = (LiveMigrationAckMessage *)Message::create_message(MIGRATION_ACK);
  ack->migration_id = _received_migration;
  ack->live_migration_stage = stage;
  ack->finish = finish;
  ack->lsn = _applied_lsn;
  ack->part_id = _receive_part;
  ack->migration_dest_id = g_node_id;
  ack->migration_src_id = _receive_source;
  msg_queue.enqueue(thd_id, ack, _receive_source);
}

void MigrationManager::receive_progress(uint64_t thd_id) {
  // Caller holds _receive_mutex. A DONE message may overtake snapshot workers.
  if (!_snapshot_ready && _snapshot_keys.size() == _expected_snapshot_rows) {
    _snapshot_ready = true;
    send_receive_ack(thd_id, SNAPSHOT_TRANS, true);
  }
  if (!_snapshot_ready) return;
  bool advanced = false;
  while (true) {
    auto next = _pending_logs.find(_applied_lsn + 1);
    if (next == _pending_logs.end()) break;
    const auto & row = next->second;
    tpcc_wl()->apply_migrated_row(row.table.c_str(), row.key, row.part,
                                 row.data.data(), row.data.size(), row.version_ts);
    ++_applied_lsn;
    runtime_monitor.note_log_row_applied(_applied_lsn);
    _pending_logs.erase(next);
    advanced = true;
  }
  if (_barrier_lsn != UINT64_MAX && _applied_lsn >= _barrier_lsn) {
    send_receive_ack(thd_id, ASYNC_LOGS, true);
    _barrier_lsn = UINT64_MAX;
  } else if (advanced) {
    send_receive_ack(thd_id, ASYNC_LOGS, false);
  }
}

void MigrationManager::broadcast_route_install(uint64_t thd_id) {
  for (uint64_t node_id = 0; node_id < g_node_cnt; ++node_id) {
    if (node_id == static_cast<uint64_t>(g_node_id)) {
      continue;
    }
    LiveMigrationMessage * msg =
        (LiveMigrationMessage *)Message::create_message(MIGRATION_MSG);
    msg->migration_id = _ctx.migration_id;
    msg->command = MIGRATION_CMD_INSTALL_ROUTE;
    msg->live_migration_stage = SYNC_EXEC;
    msg->migration_src_id = _ctx.src_node;
    msg->migration_dest_id = _ctx.dst_node;
    msg->part_id = _ctx.part_id;
    msg->finish = 1;
    msg->lsn = 0;
    msg->row_key = 0;
    msg->payload_size = 0;
    memset(msg->table_index_name, 0, TABLE_NAME_SIZE);
    memset(msg->row_data, 0, MIGRATION_BUFFER_SIZE);
    msg_queue.enqueue(thd_id, msg, node_id);
  }
}

void MigrationManager::begin_cutover(uint64_t thd_id) {
  std::lock_guard<std::recursive_mutex> visibility(glob_manager.visibility_mutex);
  pthread_mutex_lock(&_mtx);
  if (!_ctx.active || (int)g_node_id != _ctx.src_node ||
      _ctx.block_new_transactions) {
    pthread_mutex_unlock(&_mtx);
    return;
  }
  if (!squall_mode() && !remus_mode() && (getenv("RELAY_HANDOFF_CURSOR") || getenv("RELAY_HANDOFF_STEP")) && !_ctx.handoff_triggered) {
    _ctx.handoff_requested = true;
    pthread_mutex_unlock(&_mtx);
    return;
  }
  _ctx.stage = SYNC_EXEC;
  _ctx.block_new_transactions = true;
  _ctx.cutover_begin_ts = get_sys_clock();
  pthread_mutex_unlock(&_mtx);
  if (getenv("RELAY_EARLY_ADMISSION") && !squall_mode()) announce_early_admission(thd_id);

  std::vector<uint64_t> granted_txns;
  std::vector<uint64_t> waiting_txns;
  collect_cutover_txns(granted_txns, waiting_txns);

  pthread_mutex_lock(&_mtx);
  _ctx.cutover_tracked_txns.clear();
  _ctx.cutover_pending_txn_cnt = _ctx.active_txn_cnt;
  pthread_mutex_unlock(&_mtx);

  request_trace::migration_event("cutover_begin", _ctx.part_id, _ctx.cutover_begin_ts);
  runtime_monitor.update_stage(SYNC_EXEC, get_sys_clock());
  printf("[迁移阶段] 开始切换执行 迁移ID=%lu 分区=%d 已持锁事务=%zu 等待事务=%zu 开始时间=%.3fs\n",
         _ctx.migration_id, _ctx.part_id, granted_txns.size(), waiting_txns.size(),
         simulation->seconds_from_start(get_sys_clock()));
  if (!granted_txns.empty()) {
    printf("[迁移阶段] 切换期已持锁事务 分区=%d 列表:", _ctx.part_id);
    for (uint64_t txn_id : granted_txns) {
      printf(" %lu", txn_id);
    }
    printf("\n");
  }
  if (!waiting_txns.empty()) {
    printf("[迁移阶段] 切换期等待事务 分区=%d 列表:", _ctx.part_id);
    for (uint64_t txn_id : waiting_txns) {
      printf(" %lu", txn_id);
    }
    printf("\n");
  }

  for (uint64_t txn_id : waiting_txns) {
    const char * policy = getenv("RELAY_HANDOFF_POLICY");
    if (policy && !strcmp(policy,"finish")) continue;
    if (getenv("RELAY_INHERIT_WAIT") && (!policy || !strcmp(policy,"retain")))
      txn_table.capture_waiting_txn(thd_id,txn_id);
    else txn_table.restart_txn_abort(thd_id,txn_id);
  }

  maybe_finish_cutover(thd_id);
}

void MigrationManager::maybe_finish_cutover(uint64_t thd_id) {
  bool should_log_blocked = false;
  uint32_t pending_txn_cnt = 0;
  uint32_t tracked_txn_cnt = 0;
  uint32_t active_txn_cnt = 0;
  uint64_t acked_lsn = 0;
  uint64_t next_lsn = 0;
  pthread_mutex_lock(&_mtx);
  if (!_ctx.active || (int)g_node_id != _ctx.src_node ||
      !_ctx.block_new_transactions || _ctx.cutover_complete ||
      _ctx.active_txn_cnt != 0 || _ctx.acked_lsn + 1 < _ctx.next_lsn) {
    should_log_blocked = _ctx.active && (int)g_node_id == _ctx.src_node &&
                         _ctx.block_new_transactions && !_ctx.cutover_complete;
    pending_txn_cnt = _ctx.cutover_pending_txn_cnt;
    tracked_txn_cnt = _ctx.cutover_tracked_txns.size();
    active_txn_cnt = _ctx.active_txn_cnt;
    acked_lsn = _ctx.acked_lsn;
    next_lsn = _ctx.next_lsn;
    pthread_mutex_unlock(&_mtx);
    if (should_log_blocked) {
      printf("[迁移调试] 切换未完成 pending=%u tracked=%u active=%u acked_lsn=%lu next_lsn=%lu\n",
             pending_txn_cnt, tracked_txn_cnt, active_txn_cnt, acked_lsn, next_lsn);
    }
    return;
  }

  if (squall_mode() && !_pull_complete) {
    bool launch=!_pull_started;_pull_started=true;
    pthread_mutex_unlock(&_mtx);
    if (launch) squall_start_transfer(thd_id);
    return;
  }
  if (getenv("RELAY_AUDIT")) tpcc_wl()->audit_partition(_ctx.part_id, "source");
  _ctx.cutover_complete = true;
  _ctx.active = false;
  _ctx.block_new_transactions = false;
  _ctx.cutover_end_ts = get_sys_clock();
  _part_owner[_ctx.part_id] = _ctx.dst_node;
  const uint64_t migration_id = _ctx.migration_id;
  const int src_node = _ctx.src_node;
  const int dst_node = _ctx.dst_node;
  const int part_id = _ctx.part_id;
  const uint64_t cutover_begin_ts = _ctx.cutover_begin_ts;
  const uint64_t cutover_end_ts = _ctx.cutover_end_ts;
  const uint32_t success_cnt = _ctx.txn_migration_success_cnt;
  const uint32_t fail_cnt = _ctx.txn_migration_fail_cnt;
  _ctx.cutover_tracked_txns.clear();
  pthread_mutex_unlock(&_mtx);

  request_trace::migration_event("source_route_switch", part_id, cutover_end_ts);
  runtime_monitor.set_stage_text("已完成", cutover_end_ts, false);
  printf("[迁移阶段] 路由切换完成 分区=%d 源节点=%d 目标节点=%d 时间=%.3fs\n",
         part_id, src_node, dst_node,
         simulation->seconds_from_start(cutover_end_ts));
  printf("[迁移阶段] 迁移完成 迁移ID=%lu 分区=%d 切换耗时=%.6fs 成功事务=%u 失败事务=%u\n",
         migration_id, part_id, to_seconds(cutover_end_ts - cutover_begin_ts),
         success_cnt, fail_cnt);

  broadcast_route_install(thd_id);

  LiveMigrationAckMessage * ack =
      (LiveMigrationAckMessage *)Message::create_message(MIGRATION_ACK);
  ack->migration_id = migration_id;
  ack->live_migration_stage = SYNC_EXEC;
  ack->finish = 1;
  ack->part_id = part_id;
  ack->migration_src_id = src_node;
  ack->migration_dest_id = dst_node;
  ack->lsn = 0;
  msg_queue.enqueue(thd_id, ack, g_node_cnt);
}

bool MigrationManager::debug_log_cutover_event(const char * tag,
                                               TxnManager * txn) const {
  if (!txn) {
    return false;
  }

  bool should_log = false;
  bool tracked = false;
  bool registered = false;
  int part_id = -1;
  uint32_t pending_txn_cnt = 0;
  uint32_t tracked_txn_cnt = 0;
  uint32_t active_txn_cnt = 0;
  uint64_t acked_lsn = 0;
  uint64_t next_lsn = 0;

  pthread_mutex_lock(&_mtx);
  should_log = _ctx.active && (int)g_node_id == _ctx.src_node &&
               _ctx.block_new_transactions &&
               (_ctx.cutover_tracked_txns.count(txn->get_txn_id()) != 0 ||
                (txn->migration_registered && txn->migration_part == _ctx.part_id));
  if (should_log) {
    tracked = _ctx.cutover_tracked_txns.count(txn->get_txn_id()) != 0;
    registered = txn->migration_registered;
    part_id = _ctx.part_id;
    pending_txn_cnt = _ctx.cutover_pending_txn_cnt;
    tracked_txn_cnt = _ctx.cutover_tracked_txns.size();
    active_txn_cnt = _ctx.active_txn_cnt;
    acked_lsn = _ctx.acked_lsn;
    next_lsn = _ctx.next_lsn;
  }
  pthread_mutex_unlock(&_mtx);

  if (!should_log) {
    return false;
  }

  printf("[迁移调试] %s txn=%lu local=%d rc=%d rsp=%lu tracked=%d registered=%d part=%d pending=%u tracked_cnt=%u active=%u acked_lsn=%lu next_lsn=%lu\n",
         tag, txn->get_txn_id(), IS_LOCAL(txn->get_txn_id()) ? 1 : 0,
         (int)txn->get_rc(), txn->get_rsp_cnt(), tracked ? 1 : 0,
         registered ? 1 : 0, part_id, pending_txn_cnt, tracked_txn_cnt,
         active_txn_cnt, acked_lsn, next_lsn);
  return true;
}

void MigrationManager::debug_log_cutover_progress(const char * tag) const {
  uint32_t pending_txn_cnt = 0;
  uint32_t tracked_txn_cnt = 0;
  uint32_t active_txn_cnt = 0;
  uint64_t acked_lsn = 0;
  uint64_t next_lsn = 0;
  int part_id = -1;
  bool should_log = false;

  pthread_mutex_lock(&_mtx);
  should_log = _ctx.active && (int)g_node_id == _ctx.src_node &&
               _ctx.block_new_transactions;
  if (should_log) {
    pending_txn_cnt = _ctx.cutover_pending_txn_cnt;
    tracked_txn_cnt = _ctx.cutover_tracked_txns.size();
    active_txn_cnt = _ctx.active_txn_cnt;
    acked_lsn = _ctx.acked_lsn;
    next_lsn = _ctx.next_lsn;
    part_id = _ctx.part_id;
  }
  pthread_mutex_unlock(&_mtx);

  if (!should_log) {
    return;
  }

  printf("[迁移调试] %s part=%d pending=%u tracked=%u active=%u acked_lsn=%lu next_lsn=%lu\n",
         tag, part_id, pending_txn_cnt, tracked_txn_cnt, active_txn_cnt,
         acked_lsn, next_lsn);
}

void MigrationManager::handle_ack(uint64_t thd_id, LiveMigrationAckMessage * ack) {
  bool snapshot_ready = false;
  bool barrier_ready = false;
  bool need_next_barrier = false;
  bool should_cutover = false;
  uint64_t lag = 0;
  uint64_t acked_lsn = 0;
  uint64_t next_lsn = 0;
  uint64_t migration_id = 0;
  uint64_t part_id = 0;
  uint64_t snapshot_begin_ts = 0;
  uint64_t snapshot_end_ts = 0;
  uint64_t async_begin_ts = 0;

  pthread_mutex_lock(&_mtx);
  if (!_ctx.active || ack->migration_id != _ctx.migration_id) {
    pthread_mutex_unlock(&_mtx);
    return;
  }

  migration_id = _ctx.migration_id;
  part_id = _ctx.part_id;
  if (ack->live_migration_stage == SNAPSHOT_TRANS) {
    _ctx.snapshot_complete = true;
    _ctx.stage = ASYNC_LOGS;
    _ctx.snapshot_end_ts = get_sys_clock();
    _ctx.async_begin_ts = _ctx.snapshot_end_ts;
    snapshot_begin_ts = _ctx.snapshot_begin_ts;
    snapshot_end_ts = _ctx.snapshot_end_ts;
    async_begin_ts = _ctx.async_begin_ts;
    snapshot_ready = true;
  } else if (ack->live_migration_stage == ASYNC_LOGS) {
    if (ack->lsn > _ctx.acked_lsn) {
      _ctx.acked_lsn = ack->lsn;
    }
    lag = (_ctx.next_lsn == 0) ? 0 : (_ctx.next_lsn - 1 - _ctx.acked_lsn);
    acked_lsn = _ctx.acked_lsn;
    next_lsn = (_ctx.next_lsn == 0) ? 0 : (_ctx.next_lsn - 1);
    barrier_ready = ack->finish != 0;
    should_cutover = barrier_ready && lag <= MIGRATION_ASYNC_LAG_LIMIT &&
                     !_ctx.block_new_transactions;
    need_next_barrier = barrier_ready && !should_cutover &&
                        !_ctx.block_new_transactions;
  }
  pthread_mutex_unlock(&_mtx);

  if (snapshot_ready) {
    request_trace::migration_event("snapshot_ack", part_id, snapshot_end_ts);
    runtime_monitor.update_stage(ASYNC_LOGS, async_begin_ts);
    printf("[迁移阶段] 快照传输完成 迁移ID=%lu 分区=%lu 耗时=%.6fs 进入增量写集重放=%.3fs\n",
           migration_id, part_id, to_seconds(snapshot_end_ts - snapshot_begin_ts),
           simulation->seconds_from_start(async_begin_ts));
    LiveMigrationAckMessage * client_ack =
        (LiveMigrationAckMessage *)Message::create_message(MIGRATION_ACK);
    client_ack->migration_id = ack->migration_id;
    client_ack->live_migration_stage = SNAPSHOT_TRANS;
    client_ack->finish = 1;
    client_ack->part_id = ack->part_id;
    client_ack->migration_src_id = ack->migration_src_id;
    client_ack->migration_dest_id = ack->migration_dest_id;
    client_ack->lsn = 0;
    msg_queue.enqueue(thd_id, client_ack, g_node_cnt);
    send_barrier(thd_id);
    return;
  }

  if (ack->live_migration_stage == ASYNC_LOGS) {
    runtime_monitor.note_async_ack(acked_lsn, next_lsn);
  }

  if (barrier_ready) {
    printf("[迁移阶段] 增量写集重放追平 迁移ID=%lu 分区=%lu 目标已确认LSN=%lu 最新LSN=%lu 当前滞后=%lu\n",
           migration_id, part_id, acked_lsn, next_lsn, lag);
  }
  if (should_cutover) {
    begin_cutover(thd_id);
    return;
  }
  if (need_next_barrier) {
    send_barrier(thd_id);
  }
  maybe_finish_cutover(thd_id);
}

void MigrationManager::process_message(uint64_t thd_id, Message * msg) {
  if (msg->get_rtype() == SNAPSHOT_MSG) {
    auto * snapshot = (SnapshotMessage *)msg;
    const char * fault = getenv("RELAY_FAULT");
    if (fault && std::string(fault) == "drop_snapshot" && snapshot->row_key == 1 &&
        std::string(snapshot->table_index_name) == "WAREHOUSE_IDX") {
      printf("FAULT_INJECTED drop_snapshot key=1\n");
      return;
    }
    apply_snapshot_row(snapshot);
    return;
  }

  if (msg->get_rtype() == MIGRATION_ACK) {
    handle_ack(thd_id, (LiveMigrationAckMessage *)msg);
    return;
  }

  LiveMigrationMessage * lm = (LiveMigrationMessage *)msg;
  switch (lm->command) {
    case MIGRATION_CMD_SQUALL_META:
    case MIGRATION_CMD_SQUALL_META_DONE:
    case MIGRATION_CMD_SQUALL_PULL:
    case MIGRATION_CMD_SQUALL_CHUNK_DONE:
    case MIGRATION_CMD_SQUALL_COMPLETE:
      squall_process(thd_id,lm);break;
    case MIGRATION_CMD_START:
      if (transactional_ycsb::enabled()) {
        transactional_ycsb::start_received.store(true);
        if (getenv("RELAY_NO_MIGRATION")) break;
      }
      begin_migration(thd_id, lm->migration_id, lm->migration_src_id,
                      lm->migration_dest_id, lm->part_id);
      break;
    case MIGRATION_CMD_SNAPSHOT_DONE: {
      std::lock_guard<std::mutex> guard(_receive_mutex);
      if (_received_migration && _received_migration != lm->migration_id) break;
      _received_migration = lm->migration_id;
      _receive_source = lm->migration_src_id;
      _receive_part = lm->part_id;
      _expected_snapshot_rows = lm->row_key;
      receive_progress(thd_id);
      break;
    }
    case MIGRATION_CMD_BARRIER: {
      std::lock_guard<std::mutex> guard(_receive_mutex);
      if (_received_migration != lm->migration_id) break;
      _barrier_lsn = lm->lsn;
      receive_progress(thd_id);
      break;
    }
    case MIGRATION_CMD_LOG_ROW: {
      const std::string fault = getenv("RELAY_FAULT") ? getenv("RELAY_FAULT") : "none";
      if (fault == "drop_log" && lm->lsn == 1) {
        printf("FAULT_INJECTED drop_log lsn=1\n");
        break;
      }
      apply_log_row(lm);
      if (fault == "duplicate_log" && lm->lsn == 1) {
        printf("FAULT_INJECTED duplicate_log lsn=1\n");
        apply_log_row(lm);
      }
      break;
    }
    case MIGRATION_CMD_PREPARE_CUTOVER:
      begin_cutover(thd_id);
      break;
    case MIGRATION_CMD_SOURCE_FINISHED: {
      if ((int)g_node_id != lm->migration_dest_id || lm->migration_id != current_migration_id()) break;
      if (!can_install_handoff(lm->lsn)) {
        auto * delayed=static_cast<LiveMigrationMessage *>(Message::create_message(MIGRATION_MSG));
        delayed->migration_id=lm->migration_id; delayed->command=lm->command;
        delayed->migration_src_id=lm->migration_src_id; delayed->migration_dest_id=lm->migration_dest_id;
        delayed->part_id=lm->part_id; delayed->live_migration_stage=lm->live_migration_stage;
        delayed->finish=0; delayed->lsn=lm->lsn; delayed->version_ts=lm->version_ts;
        delayed->row_key=lm->row_key; delayed->payload_size=0;
        work_queue.enqueue(thd_id,delayed,false); break;
      }
      glob_manager.lock_manager.retire_inherited_attempt(thd_id,lm->row_key,lm->version_ts);
      printf("RELAY_QUEUE source_finished txn=%lu snapshot=%lu required_lsn=%lu node=%u time_ns=%lu\n",
             lm->row_key,lm->version_ts,lm->lsn,g_node_id,get_sys_clock());
      break;
    }
    case MIGRATION_CMD_ADMIT_TARGET: {
      if ((int)g_node_id != lm->migration_dest_id) break;
      if (!can_install_handoff(lm->lsn)) {
        auto * delayed = static_cast<LiveMigrationMessage *>(Message::create_message(MIGRATION_MSG));
        delayed->migration_id = lm->migration_id; delayed->command = lm->command;
        delayed->migration_src_id = lm->migration_src_id; delayed->migration_dest_id = lm->migration_dest_id;
        delayed->part_id = lm->part_id; delayed->live_migration_stage = lm->live_migration_stage;
        delayed->finish = 0; delayed->lsn = lm->lsn; delayed->version_ts = lm->version_ts; delayed->payload_size = 0;
        work_queue.enqueue(thd_id, delayed, false); break;
      }
      pthread_mutex_lock(&_mtx);
      if (_ctx.cutover_complete) { pthread_mutex_unlock(&_mtx); break; }
      _early_admission = true; _early_snapshot = lm->version_ts;
      uint64_t admission_time = get_sys_clock();
      _part_owner[lm->part_id] = g_node_id;
      pthread_mutex_unlock(&_mtx);
      printf("RELAY_GATE admit_target part=%d closed_snapshot=%lu required_lsn=%lu node=%u time_ns=%lu\n",
             lm->part_id, lm->version_ts, lm->lsn, g_node_id, admission_time);
      auto * ack = static_cast<LiveMigrationAckMessage *>(Message::create_message(MIGRATION_ACK));
      ack->migration_id = lm->migration_id; ack->live_migration_stage = ASYNC_LOGS; ack->finish = 1;
      ack->part_id = lm->part_id; ack->migration_src_id = lm->migration_src_id;
      ack->migration_dest_id = lm->migration_dest_id; ack->lsn = lm->lsn;
      msg_queue.enqueue(thd_id, ack, g_node_cnt); break;
    }
    case MIGRATION_CMD_INSTALL_ROUTE: {
      std::lock_guard<std::recursive_mutex> visibility(glob_manager.visibility_mutex);
      std::lock_guard<std::mutex> receive(_receive_mutex);
      if ((int)g_node_id == lm->migration_dest_id && getenv("RELAY_AUDIT"))
        tpcc_wl()->audit_partition(lm->part_id, "destination");
      install_route(lm->part_id, lm->migration_dest_id);
      request_trace::migration_event("route_installed", lm->part_id, get_sys_clock());
      pthread_mutex_lock(&_mtx);
      _ctx.cutover_complete = true;
      _ctx.active = false;
      if (_early_admission) printf("RELAY_GATE open_target part=%d node=%u time_ns=%lu\n", lm->part_id, g_node_id, get_sys_clock());
      pthread_mutex_unlock(&_mtx);
      runtime_monitor.set_stage_text("已完成", get_sys_clock(), false);
      printf("[迁移阶段] 安装新路由 分区=%d 新拥有者=%d 当前节点=%u\n",
             lm->part_id, lm->migration_dest_id, g_node_id);
      break;
    }
    case MIGRATION_CMD_FINISH:
    case MIGRATION_CMD_FAIL:
    default:
      break;
  }
}

bool MigrationManager::is_part_blocked(uint64_t part_id) const {
  return _ctx.active && _ctx.block_new_transactions &&
         _ctx.part_id == (int)part_id;
}

bool MigrationManager::is_part_migrating(uint64_t part_id) const {
  return _ctx.active && _ctx.part_id == (int)part_id;
}

uint64_t MigrationManager::current_migration_id() const { return _ctx.migration_id; }

uint64_t MigrationManager::snapshot_timestamp() const { return _ctx.snapshot_ts; }
void MigrationManager::note_snapshot_sent() {
  pthread_mutex_lock(&_mtx);
  ++_ctx.snapshot_rows;
  pthread_mutex_unlock(&_mtx);
}

int MigrationManager::handoff_destination(TxnManager * txn, uint64_t & required_lsn) {
  if (!getenv("RELAY_ACTIVE_HANDOFF")) return -1;
  pthread_mutex_lock(&_mtx);
  int dst = -1;
  const char * policy=getenv("RELAY_HANDOFF_POLICY");
  const char * steps=getenv("RELAY_STREAM_STEPS");
  const char * requested=getenv("RELAY_HANDOFF_STEP");
  if (!requested) requested=getenv("RELAY_HANDOFF_CURSOR");
  auto * tpcc=static_cast<TPCCTxnManager *>(txn);
  uint64_t cursor=getenv("RELAY_HANDOFF_STEP")?tpcc->procedure_steps:uint64_t(tpcc->state);
  bool prefetch=_ctx.handoff_requested && requested && cursor<strtoull(requested,nullptr,10) &&
      steps && strtoull(steps,nullptr,10)>0 && (!policy || !strcmp(policy,"retain"));
  if (_ctx.active && (_ctx.block_new_transactions || prefetch) && _ctx.snapshot_complete &&
      (int)g_node_id == _ctx.src_node && txn->migration_registered &&
      txn->migration_part == _ctx.part_id) {
    dst = _ctx.dst_node; required_lsn = _ctx.next_lsn - 1;
  }
  pthread_mutex_unlock(&_mtx);
  return dst;
}

bool MigrationManager::can_install_handoff(uint64_t required_lsn) {
  std::lock_guard<std::mutex> receive(_receive_mutex);
  return _snapshot_ready && _applied_lsn >= required_lsn;
}

void MigrationManager::trigger_handoff_at_cursor(TxnManager * txn, uint64_t cursor) {
  const char * requested = getenv("RELAY_HANDOFF_CURSOR");
  if (getenv("RELAY_HANDOFF_STEP")) requested=getenv("RELAY_HANDOFF_STEP");
  if (!requested || cursor != strtoull(requested, nullptr, 10)) return;
  pthread_mutex_lock(&_mtx);
  bool trigger = _ctx.active && _ctx.handoff_requested && !_ctx.handoff_triggered &&
                 (int)g_node_id == _ctx.src_node && txn->migration_registered &&
                 txn->migration_part == _ctx.part_id;
  if (trigger) _ctx.handoff_triggered = true;
  pthread_mutex_unlock(&_mtx);
  if (trigger) {
    printf("RELAY_TRIGGER txn=%lu snapshot=%lu cursor=%lu node=%u time_ns=%lu mode=controlled_progress\n", txn->get_txn_id(), txn->get_timestamp(), cursor, g_node_id, get_sys_clock());
    begin_cutover(txn->get_thd_id());
  }
}

void MigrationManager::announce_early_admission(uint64_t thd_id) {
  auto * m = static_cast<LiveMigrationMessage *>(Message::create_message(MIGRATION_MSG));
  m->migration_id = _ctx.migration_id; m->command = MIGRATION_CMD_ADMIT_TARGET;
  m->migration_src_id = _ctx.src_node; m->migration_dest_id = _ctx.dst_node;
  m->part_id = _ctx.part_id; m->live_migration_stage = SYNC_EXEC; m->finish = 0;
  m->lsn = _ctx.next_lsn - 1; m->version_ts = stable_clock::enabled() ? stable_clock::snapshot() : glob_manager.get_ts(thd_id); m->payload_size = 0; m->row_key = 0;
  memset(m->table_index_name, 0, TABLE_NAME_SIZE); memset(m->row_data, 0, MIGRATION_BUFFER_SIZE);
  printf("RELAY_GATE close_source part=%d closed_snapshot=%lu required_lsn=%lu node=%u time_ns=%lu\n",
         m->part_id, m->version_ts, m->lsn, g_node_id, get_sys_clock());
  msg_queue.enqueue(thd_id, m, _ctx.dst_node);
}

bool MigrationManager::destination_gate_closed() const {
  if (remus_mode() || squall_mode()) return false;
  pthread_mutex_lock(&_mtx);
  bool closed = _ctx.active && !_ctx.cutover_complete && (int)g_node_id == _ctx.dst_node;
  pthread_mutex_unlock(&_mtx); return closed;
}

bool MigrationManager::destination_continuation_ready(uint64_t part) const {
  pthread_mutex_lock(&_mtx);
  bool ready = _part_owner[part] == g_node_id &&
      (part != (uint64_t)_ctx.part_id || _ctx.cutover_complete);
  pthread_mutex_unlock(&_mtx); return ready;
}

void MigrationManager::notify_source_finished(TxnManager * txn) {
  if (!getenv("RELAY_INHERIT_WAIT") || txn->relay_source || txn->relay_target) return;
  pthread_mutex_lock(&_mtx);
  if (!txn->migration_registered || !_ctx.block_new_transactions || (int)g_node_id != _ctx.src_node) {
    pthread_mutex_unlock(&_mtx); return;
  }
  auto * m=static_cast<LiveMigrationMessage *>(Message::create_message(MIGRATION_MSG));
  m->migration_id=_ctx.migration_id; m->command=MIGRATION_CMD_SOURCE_FINISHED;
  m->migration_src_id=_ctx.src_node; m->migration_dest_id=_ctx.dst_node;
  m->part_id=_ctx.part_id; m->live_migration_stage=SYNC_EXEC; m->finish=0;
  m->lsn=_ctx.next_lsn-1; m->version_ts=txn->get_timestamp(); m->row_key=txn->get_txn_id();
  m->payload_size=0; memset(m->table_index_name,0,TABLE_NAME_SIZE); memset(m->row_data,0,MIGRATION_BUFFER_SIZE);
  pthread_mutex_unlock(&_mtx);
  msg_queue.enqueue(txn->get_thd_id(),m,m->migration_dest_id);
}


bool MigrationManager::remus_mode() {
  const char * mode = getenv("RELAY_COMPARISON_PROTOCOL");
  return mode && !strcmp(mode,"remus");
}
bool MigrationManager::squall_mode() {
  const char * mode = getenv("RELAY_COMPARISON_PROTOCOL");
  return mode && !strcmp(mode,"squall");
}
bool MigrationManager::prepare_remus_shadow(TxnManager * txn) {
  if (!remus_mode() || !IS_LOCAL(txn->get_txn_id()) || txn->remus_shadow_validated) return false;
  if (txn->remus_shadow_pending) return true;
  uint64_t lsn=0;
  int destination=handoff_destination(txn,lsn);
  if (destination<0) return false;
  auto * t=static_cast<TPCCTxnManager *>(txn);
  auto writes = t->export_remus_writes();
  if (writes.empty()) return false;
  t->remus_shadow_pending=true;
  t->relay_peer=destination;
  auto * msg=static_cast<RelayHandoffMessage *>(Message::create_message(t,RELAY_HANDOFF));
  msg->checkpoint=std::move(writes);
  msg->required_lsn=lsn;msg->sequence=1;msg->final_frame=1;
  t->query->partitions_touched.add_unique(GET_PART_ID(0,destination));
  printf("REMUS_SHADOW sent txn=%lu snapshot=%lu read_snapshot=%lu steps=%lu node=%u time_ns=%lu\n",
         t->get_txn_id(),t->get_timestamp(),t->get_snapshot_timestamp(),t->procedure_steps,g_node_id,get_sys_clock());
  msg_queue.enqueue(t->get_thd_id(),msg,destination);
  // This write message is the prepare request to the shadow participant.
  t->send_prepare_messages();
  return true;
}


LiveMigrationMessage * MigrationManager::squall_message(int command) {
  auto * m=static_cast<LiveMigrationMessage *>(Message::create_message(MIGRATION_MSG));
  m->migration_id=_ctx.migration_id;m->command=command;
  m->migration_src_id=_ctx.src_node;m->migration_dest_id=_ctx.dst_node;
  m->part_id=_ctx.part_id;m->live_migration_stage=SYNC_EXEC;
  m->finish=0;m->lsn=0;m->row_key=0;m->version_ts=0;m->payload_size=0;
  memset(m->table_index_name,0,TABLE_NAME_SIZE);memset(m->row_data,0,MIGRATION_BUFFER_SIZE);
  return m;
}
void MigrationManager::squall_start_transfer(uint64_t thd_id) {
  std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
  std::lock_guard<std::recursive_mutex> visibility(glob_manager.visibility_mutex);
  _ctx.snapshot_ts=stable_clock::enabled()?stable_clock::allocated():glob_manager.get_ts(thd_id);
  printf("SQUALL_EVENT initialization_granted part=%d time_ns=%lu\n",_ctx.part_id,get_sys_clock());
  uint64_t id=0;
  for (auto table:kMigrationIndexes) {
    std::vector<row_t *> rows;
    auto iter=tpcc_wl()->indexes[table]->getBeginIterator(_ctx.part_id);
    while (!iter.IsEnd()) {rows.push_back(static_cast<row_t *>((*iter).second->location));++iter;}
    std::sort(rows.begin(),rows.end(),[](row_t * a,row_t * b){return a->get_primary_key()<b->get_primary_key();});
    uint64_t bytes=0;
    for (auto * row:rows) {
      if (!bytes || bytes+row->get_tuple_size()>8*1024*1024) {
        ++id;bytes=0;_pull_chunks[id].table=table;_pull_chunks[id].first=row->get_primary_key();
      }
      auto & chunk=_pull_chunks[id];chunk.rows.push_back(row);chunk.last=row->get_primary_key();bytes+=row->get_tuple_size();
    }
  }
  for (auto & pair:_pull_chunks) {
    auto * m=squall_message(MIGRATION_CMD_SQUALL_META);auto & c=pair.second;
    m->lsn=pair.first;m->row_key=c.first;m->version_ts=c.last;
    strncpy(m->table_index_name,c.table.c_str(),TABLE_NAME_SIZE-1);
    msg_queue.enqueue(thd_id,m,_ctx.dst_node);
  }
  auto * done=squall_message(MIGRATION_CMD_SQUALL_META_DONE);
  done->row_key=_pull_chunks.size();done->version_ts=_ctx.snapshot_ts;
  msg_queue.enqueue(thd_id,done,_ctx.dst_node);
  install_route(_ctx.part_id,_ctx.dst_node);
  _pull_query_progress=true;
  printf("SQUALL_EVENT directory_sent chunks=%zu chunk_bytes_limit=8388608 time_ns=%lu\n",_pull_chunks.size(),get_sys_clock());
}
void MigrationManager::squall_request(uint64_t thd_id,uint64_t id,bool reactive) {
  auto & c=_pull_chunks.at(id);
  if(c.ready || (c.requested && (!reactive || c.reactive))) return;
  const bool promote=c.requested;
  c.requested=true;
  c.reactive=reactive;
  auto * m=squall_message(MIGRATION_CMD_SQUALL_PULL);m->lsn=id;m->finish=reactive;m->version_ts=promote;
  msg_queue.enqueue(thd_id,m,_ctx.src_node);
  printf("SQUALL_PULL %s chunk=%lu reactive=%u node=%u time_ns=%lu\n",promote?"promote":"request",id,reactive,g_node_id,get_sys_clock());
}
void MigrationManager::squall_check_progress(uint64_t thd_id) {
  if ((int)g_node_id!=_ctx.dst_node)return;
  if (!_pull_directory_ready && _pull_chunks.size()==_pull_meta_expected) {
    _pull_directory_ready=true;_pull_query_progress=true;
    pthread_mutex_lock(&_mtx);_early_admission=true;_ctx.snapshot_complete=true;
    _part_owner[_ctx.part_id]=g_node_id;pthread_mutex_unlock(&_mtx);
    auto * ack=static_cast<LiveMigrationAckMessage *>(Message::create_message(MIGRATION_ACK));
    ack->migration_id=_ctx.migration_id;ack->live_migration_stage=ASYNC_LOGS;ack->finish=1;
    ack->part_id=_ctx.part_id;ack->migration_src_id=_ctx.src_node;ack->migration_dest_id=_ctx.dst_node;ack->lsn=0;
    msg_queue.enqueue(thd_id,ack,g_node_cnt);
    printf("SQUALL_EVENT target_admit chunks=%zu node=%u time_ns=%lu\n",_pull_chunks.size(),g_node_id,get_sys_clock());
  }
  if (!_pull_directory_ready || _pull_complete)return;
  bool complete=true;
  for(auto & pair:_pull_chunks) {
    auto & c=pair.second;
    // A background transfer may be in flight during execution. Install the
    // complete range as one partition task, between transactions or while
    // the owning transaction is suspended on this very range.
    bool can_install = _partition_holder.first == UINT64_MAX || _blocking_chunk == pair.first;
    if (!c.ready && c.received == c.expected && can_install) {
      assert(c.incoming.size() == c.expected);
      printf("SQUALL_PULL install_begin chunk=%lu node=%u time_ns=%lu\n", pair.first, g_node_id, get_sys_clock());
      for (const auto & row : c.incoming) {
        tpcc_wl()->apply_migrated_row(c.table.c_str(), row.key, _ctx.part_id,
                                     row.image.data(), row.image.size(), row.stamp);
        if (row.stamp > _ctx.snapshot_ts && getenv("RELAY_OPERATION_TRACE")) {
          row_t * installed = nullptr;
          assert(tpcc_wl()->find_migrated_row(c.table, row.key, _ctx.part_id, installed));
          std::string actual(row.image.size(), 0);
          installed->manager->copy_committed(&actual[0], row.stamp);
          assert(actual == row.image);
          printf("SQUALL_VERSION installed table=%s key=%lu commit_ts=%lu node=%u time_ns=%lu\n",
                 c.table.c_str(), row.key, row.stamp, g_node_id, get_sys_clock());
        }
        runtime_monitor.note_snapshot_row_applied();
      }
      c.incoming.clear();
      c.ready=true;_pull_query_progress=true;printf("SQUALL_PULL installed chunk=%lu versions=%lu node=%u time_ns=%lu\n",pair.first,c.received,g_node_id,get_sys_clock());
    }
    complete &= c.ready;
  }
  if (_blocking_chunk && _pull_chunks.at(_blocking_chunk).ready) {
    _blocking_chunk = 0;
    for (auto * wake : _range_waiters) work_queue.enqueue(thd_id, wake, false);
    _range_waiters.clear();
    _pull_query_progress = true;
  }
  if(complete) {
    _pull_complete=true;_snapshot_ready=true;
    for (auto * wake : _partition_waiters) work_queue.enqueue(thd_id, wake, false);
    _partition_waiters.clear();
    request_trace::migration_event("squall_copy_complete",_ctx.part_id,get_sys_clock());
    auto * m=squall_message(MIGRATION_CMD_SQUALL_COMPLETE);
    msg_queue.enqueue(thd_id,m,_ctx.src_node);
  }
}
void MigrationManager::squall_note_row(SnapshotMessage * m) {
  std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
  bool found=false;
  for(auto & pair:_pull_chunks) {
    auto & c=pair.second;
    if(c.table==m->table_index_name && c.first<=m->row_key && m->row_key<=c.last) {
      c.incoming.push_back({m->row_key, m->version_ts, std::string(m->snapshot_buffer,m->payload_size)});
      ++c.received; found=true; break;
    }
  }
  assert(found);squall_check_progress(0);
}
void MigrationManager::squall_process(uint64_t thd_id,LiveMigrationMessage * m) {
  assert(squall_mode());
  std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
  switch(m->command) {
  case MIGRATION_CMD_SQUALL_META: {
    auto & c=_pull_chunks[m->lsn];c.table=m->table_index_name;c.first=m->row_key;c.last=m->version_ts;
    squall_check_progress(thd_id);break;
  }
  case MIGRATION_CMD_SQUALL_META_DONE:
    _pull_meta_expected=m->row_key;_ctx.snapshot_ts=m->version_ts;squall_check_progress(thd_id);break;
  case MIGRATION_CMD_SQUALL_PULL: {
    assert((int)g_node_id==_ctx.src_node);
    // A pull is an exclusive partition task. An admitted source-local
    // transaction finishes before its updated versions are extracted.
    if (m->version_ts) {
      assert(m->finish);
      MessageThread::flush_pending(_ctx.dst_node);
      printf("SQUALL_PULL expedite chunk=%lu queued=%u node=%u time_ns=%lu\n",m->lsn,_pull_chunks.at(m->lsn).sent,g_node_id,get_sys_clock());
    }
    if (!_pull_chunks.at(m->lsn).sent)
      _source_pulls[m->lsn] = _source_pulls[m->lsn] || m->finish;
    break;
  }
  case MIGRATION_CMD_SQUALL_CHUNK_DONE:
    _pull_chunks.at(m->lsn).expected=m->row_key;squall_check_progress(thd_id);break;
  case MIGRATION_CMD_SQUALL_COMPLETE:
    _pull_complete=true;_ctx.snapshot_complete=true;
    request_trace::migration_event("snapshot_ack",_ctx.part_id,get_sys_clock());
    maybe_finish_cutover(thd_id);break;
  default:assert(false);
  }
}
void MigrationManager::squall_send_chunk(uint64_t thd_id, uint64_t id, bool reactive) {
    auto & c=_pull_chunks.at(id);if(c.sent)return;c.sent=true;
    uint64_t versions=0,bytes=0;
    for(auto * row:c.rows) for(auto & image:row->manager->export_history(UINT64_MAX)) {
      auto * s=static_cast<SnapshotMessage *>(Message::create_message(SNAPSHOT_MSG));
      s->migration_id=_ctx.migration_id;s->part_id=_ctx.part_id;s->finish=0;
      s->row_key=row->get_primary_key();s->version_ts=image.timestamp;s->payload_size=image.bytes.size();
      memset(s->table_index_name,0,TABLE_NAME_SIZE);strncpy(s->table_index_name,c.table.c_str(),TABLE_NAME_SIZE-1);
      memset(s->snapshot_buffer,0,MIGRATION_BUFFER_SIZE);assert(s->payload_size<=MIGRATION_BUFFER_SIZE);
      memcpy(s->snapshot_buffer,image.bytes.data(),image.bytes.size());
      ++versions;bytes+=image.bytes.size();note_snapshot_sent();msg_queue.enqueue(thd_id,s,_ctx.dst_node);
    }
    auto * done=squall_message(MIGRATION_CMD_SQUALL_CHUNK_DONE);done->lsn=id;done->row_key=versions;
    msg_queue.enqueue(thd_id,done,_ctx.dst_node);
    printf("SQUALL_PULL sent chunk=%lu reactive=%u rows=%zu versions=%lu bytes=%lu node=%u time_ns=%lu\n",id,reactive,c.rows.size(),versions,bytes,g_node_id,get_sys_clock());
}

bool MigrationManager::squall_contains_local_payment(TPCCClientQueryMessage * q) {
  if (q->by_last_name || q->w_id != q->c_w_id) return false;
  auto local = [&](const char * table, uint64_t key) {
    for (const auto & entry : _pull_chunks) {
      const auto & chunk = entry.second;
      if (chunk.table == table && chunk.first <= key && key <= chunk.last)
        return !chunk.sent && !_source_pulls.count(entry.first);
    }
    return false;
  };
  if (transactional_ycsb::enabled()) {
    const uint64_t id=q->c_id-1, seed=uint64_t(q->h_amount), part=wh_to_part(q->w_id);
    for (uint64_t pos=0; pos<transactional_ycsb::count(id,seed); ++pos)
      if (!local("USER_IDX", transactional_ycsb::operation(id,seed,part,pos).key)) return false;
    return true;
  }
  if (!local("WAREHOUSE_IDX", q->w_id) || !local("DISTRICT_IDX", distKey(q->d_id, q->w_id))) return false;
  const char * batch = getenv("RELAY_PAYMENT_BATCH");
  uint64_t count = batch ? strtoull(batch, nullptr, 10) : 1;
  count=benchmark_batch(q->w_id,q->d_id,q->c_id,q->h_amount,count);
  for (uint64_t i = 0; i < count; ++i) {
    uint64_t customer = 1 + (q->c_id - 1 + i) % g_cust_per_dist;
    if (!local("CUSTOMER_ID_IDX", custKey(customer, q->c_d_id, q->c_w_id))) return false;
  }
  return true;
}
bool MigrationManager::squall_forward_query(TPCCClientQueryMessage * q,uint64_t thd_id) {
  if(!squall_mode() || !_ctx.active || !_ctx.block_new_transactions || (int)g_node_id!=_ctx.src_node || wh_to_part(q->w_id)!=(uint64_t)_ctx.part_id)return false;
  // The metadata initialization lock has not been granted while old work runs.
  std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
  if (!_pull_started || _pull_chunks.empty() || _squall_local_request.load()) {
    squall_defer_query(q);
    return true;
  }
  if (_source_pulls.empty() && squall_contains_local_payment(q)) {
    _squall_local_request.store(q->client_startts);
    printf("SQUALL_QUERY local_begin request=%lu node=%u time_ns=%lu\n",
           q->client_startts, g_node_id, get_sys_clock());
    return false;
  }
  printf("SQUALL_QUERY forwarded request=%lu client=%lu node=%u time_ns=%lu\n",q->client_startts,q->origin_client_id,g_node_id,get_sys_clock());
  msg_queue.enqueue(thd_id,q,_ctx.dst_node);return true;
}
bool MigrationManager::squall_query_ready(TPCCClientQueryMessage * q,uint64_t thd_id) {
  if(!squall_mode() || !_ctx.active || (int)g_node_id!=_ctx.dst_node || wh_to_part(q->w_id)!=(uint64_t)_ctx.part_id)return true;
  std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
  return _pull_directory_ready && !_blocking_chunk && (_pull_complete || _partition_holder.first == UINT64_MAX);
}

bool MigrationManager::squall_access_ready(TPCCTxnManager * txn, const char * index,
                                           uint64_t key, uint64_t part) {
  std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
  if (!_ctx.active || _pull_complete || (int)g_node_id != _ctx.dst_node ||
      part != (uint64_t)_ctx.part_id) return true;
  assert(_pull_directory_ready);
  auto attempt = std::make_pair(txn->get_txn_id(), txn->get_timestamp());
  if (_partition_holder.first != UINT64_MAX && _partition_holder != attempt) {
    _partition_waiters.push_back(Message::create_message(txn, SQUALL_RESUME));
    return false;
  }
  _partition_holder = attempt;
  uint64_t id = _blocking_chunk;
  if (!id) {
    auto range = std::find_if(_pull_chunks.begin(), _pull_chunks.end(), [&](const auto & entry) {
      const auto & chunk = entry.second;
      return chunk.table == index && chunk.first <= key && key <= chunk.last;
    });
    assert(range != _pull_chunks.end());
    if (range->second.ready) {
      if (getenv("RELAY_OPERATION_TRACE"))
        printf("SQUALL_ACCESS ready txn=%lu snapshot=%lu state=%u key=%lu chunk=%lu node=%u time_ns=%lu\n",
               txn->get_txn_id(), txn->get_timestamp(), (unsigned)txn->state, key, range->first, g_node_id, get_sys_clock());
      return true;
    }
    id = range->first;
    _blocking_chunk = id;
    printf("SQUALL_ACCESS miss txn=%lu snapshot=%lu state=%u key=%lu chunk=%lu node=%u time_ns=%lu\n",
           txn->get_txn_id(), txn->get_timestamp(), (unsigned)txn->state, key, id, g_node_id, get_sys_clock());
    squall_request(txn->get_thd_id(), id, true);
  }
  _range_waiters.push_back(Message::create_message(txn, SQUALL_RESUME));
  squall_check_progress(txn->get_thd_id());
  return false;
}
void MigrationManager::squall_defer_query(TPCCClientQueryMessage * q) {
  std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
  _pull_waiting_queries.push_back(q);_pull_query_progress=true;
}
void MigrationManager::squall_background_tick(uint64_t thd_id) {
  if(!squall_mode())return;
  std::lock_guard<std::recursive_mutex> guard(_pull_mutex);
  if ((int)g_node_id == _ctx.src_node && _pull_started && !_squall_local_request.load()) {
    if (!_source_pulls.empty()) {
      auto next = std::find_if(_source_pulls.begin(), _source_pulls.end(),
                               [](const auto & entry) { return entry.second; });
      if (next == _source_pulls.end()) next = _source_pulls.begin();
      squall_send_chunk(thd_id, next->first, next->second);
      _source_pulls.erase(next);
    }
    if (!_pull_waiting_queries.empty()) _pull_query_progress = true;
  }
  if(_pull_query_progress) {
    _pull_query_progress=false;
    if (_pull_directory_ready && !_pull_complete) squall_check_progress(thd_id);
    std::vector<TPCCClientQueryMessage *> pending;
    for(auto * q:_pull_waiting_queries) {
      bool ready=(int)g_node_id==_ctx.src_node ? (_pull_started && !_squall_local_request.load()) : squall_query_ready(q,thd_id);
      if(ready)work_queue.enqueue(thd_id,q,false);else pending.push_back(q);
    }
    _pull_waiting_queries.swap(pending);
  }
  if(!_ctx.active || (int)g_node_id!=_ctx.dst_node)return;
  if(!_pull_directory_ready || _pull_complete || get_sys_clock()<_pull_next_background_ns)return;
  // Only one asynchronous request is in flight; reactive requests can preempt.
  for(auto & pair:_pull_chunks) if(pair.second.requested && !pair.second.ready)return;
  for(auto & pair:_pull_chunks) if(!pair.second.ready) {
    squall_request(thd_id,pair.first,false);_pull_next_background_ns=get_sys_clock()+200000000ULL;break;
  }
}
