#include "stable_clock.h"
#include "attempt_trace.h"
/*
   Copyright 2016 Massachusetts Institute of Technology
   Modified for the Relay transaction migration prototype.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

#include "helper.h"
#include "txn.h"
#include "runtime_monitor.h"
#include "row.h"
#include "row_mvcc2pl.h"
#include "wl.h"
#include "query.h"
#include "thread.h"
#include "mem_alloc.h"
#include "occ.h"
#include "row_occ.h"
#include "table.h"
#include "catalog.h"
#include "index_btree.h"
#include "index_hash.h"
#include "migration_index_hash.h"
#include "msg_queue.h"
#include "pool.h"
#include "message.h"
#include "ycsb_query.h"
#include "tpcc_query.h"
#include "pps_query.h"
#include "array.h"
#include "maat.h"
#include "manager.h"
#include "migration_manager.h"
#include "work_queue.h"
class Manager;
void TxnStats::init() {
  starttime=0;
  wait_starttime=get_sys_clock();
  total_process_time=0;
  process_time=0;
  total_local_wait_time=0;
  local_wait_time=0;
  total_remote_wait_time=0;
  remote_wait_time=0;
  total_twopc_time=0;
  twopc_time=0;
  write_cnt = 0;
  abort_cnt = 0;

   total_work_queue_time = 0;
   work_queue_time = 0;
   total_cc_block_time = 0;
   cc_block_time = 0;
   total_cc_time = 0;
   cc_time = 0;
   total_work_queue_cnt = 0;
   work_queue_cnt = 0;
   total_msg_queue_time = 0;
   msg_queue_time = 0;
   total_abort_time = 0;

   clear_short();
}

void TxnStats::clear_short() {

   work_queue_time_short = 0;
   cc_block_time_short = 0;
   cc_time_short = 0;
   msg_queue_time_short = 0;
   process_time_short = 0;
   network_time_short = 0;
}

void TxnStats::reset() {
  wait_starttime=get_sys_clock();
  total_process_time += process_time;
  process_time = 0;
  total_local_wait_time += local_wait_time;
  local_wait_time = 0;
  total_remote_wait_time += remote_wait_time;
  remote_wait_time = 0;
  total_twopc_time += twopc_time;
  twopc_time = 0;
  write_cnt = 0;

  total_work_queue_time += work_queue_time;
  work_queue_time = 0;
  total_cc_block_time += cc_block_time;
  cc_block_time = 0;
  total_cc_time += cc_time;
  cc_time = 0;
  total_work_queue_cnt += work_queue_cnt;
  work_queue_cnt = 0;
  total_msg_queue_time += msg_queue_time;
  msg_queue_time = 0;

  clear_short();

}

void TxnStats::abort_stats(uint64_t thd_id) {
    total_process_time += process_time;
    total_local_wait_time += local_wait_time;
    total_remote_wait_time += remote_wait_time;
    total_twopc_time += twopc_time;
    total_work_queue_time += work_queue_time;
    total_msg_queue_time += msg_queue_time;
    total_cc_block_time += cc_block_time;
    total_cc_time += cc_time;
    total_work_queue_cnt += work_queue_cnt;
    assert(total_process_time >= process_time);

    INC_STATS(thd_id,lat_s_rem_work_queue_time,total_work_queue_time);
    INC_STATS(thd_id,lat_s_rem_msg_queue_time,total_msg_queue_time);
    INC_STATS(thd_id,lat_s_rem_cc_block_time,total_cc_block_time);
    INC_STATS(thd_id,lat_s_rem_cc_time,total_cc_time);
    INC_STATS(thd_id,lat_s_rem_process_time,total_process_time);
}

void TxnStats::commit_stats(uint64_t thd_id, uint64_t txn_id, uint64_t batch_id, uint64_t timespan_long, uint64_t timespan_short) {
  total_process_time += process_time;
  total_local_wait_time += local_wait_time;
  total_remote_wait_time += remote_wait_time;
  total_twopc_time += twopc_time;
  total_work_queue_time += work_queue_time;
  total_msg_queue_time += msg_queue_time;
  total_cc_block_time += cc_block_time;
  total_cc_time += cc_time;
  total_work_queue_cnt += work_queue_cnt;
  assert(total_process_time >= process_time);

#if CC_ALG == CALVIN

    INC_STATS(thd_id,lat_s_loc_work_queue_time,work_queue_time);
    INC_STATS(thd_id,lat_s_loc_msg_queue_time,msg_queue_time);
    INC_STATS(thd_id,lat_s_loc_cc_block_time,cc_block_time);
    INC_STATS(thd_id,lat_s_loc_cc_time,cc_time);
    INC_STATS(thd_id,lat_s_loc_process_time,process_time);
  // latency from start of transaction at this node
  PRINT_LATENCY("lat_l %ld %ld %ld %f %f %f %f %f %f\n"
          , txn_id
          , batch_id
          , total_work_queue_cnt
          , (double) timespan_long / BILLION
          , (double) total_work_queue_time / BILLION
          , (double) total_msg_queue_time / BILLION
          , (double) total_cc_block_time / BILLION
          , (double) total_cc_time / BILLION
          , (double) total_process_time / BILLION
          );
#else
  // latency from start of transaction
  if (IS_LOCAL(txn_id)) {
    INC_STATS(thd_id,lat_l_loc_work_queue_time,total_work_queue_time);
    INC_STATS(thd_id,lat_l_loc_msg_queue_time,total_msg_queue_time);
    INC_STATS(thd_id,lat_l_loc_cc_block_time,total_cc_block_time);
    INC_STATS(thd_id,lat_l_loc_cc_time,total_cc_time);
    INC_STATS(thd_id,lat_l_loc_process_time,total_process_time);
    INC_STATS(thd_id,lat_l_loc_abort_time,total_abort_time);

    INC_STATS(thd_id,lat_s_loc_work_queue_time,work_queue_time);
    INC_STATS(thd_id,lat_s_loc_msg_queue_time,msg_queue_time);
    INC_STATS(thd_id,lat_s_loc_cc_block_time,cc_block_time);
    INC_STATS(thd_id,lat_s_loc_cc_time,cc_time);
    INC_STATS(thd_id,lat_s_loc_process_time,process_time);

    INC_STATS(thd_id,lat_short_work_queue_time,work_queue_time_short);
    INC_STATS(thd_id,lat_short_msg_queue_time,msg_queue_time_short);
    INC_STATS(thd_id,lat_short_cc_block_time,cc_block_time_short);
    INC_STATS(thd_id,lat_short_cc_time,cc_time_short);
    INC_STATS(thd_id,lat_short_process_time,process_time_short);
    INC_STATS(thd_id,lat_short_network_time,network_time_short);


  }
  else {
    INC_STATS(thd_id,lat_l_rem_work_queue_time,total_work_queue_time);
    INC_STATS(thd_id,lat_l_rem_msg_queue_time,total_msg_queue_time);
    INC_STATS(thd_id,lat_l_rem_cc_block_time,total_cc_block_time);
    INC_STATS(thd_id,lat_l_rem_cc_time,total_cc_time);
    INC_STATS(thd_id,lat_l_rem_process_time,total_process_time);
  }
  if (IS_LOCAL(txn_id)) {
    PRINT_LATENCY("lat_s %ld %ld %f %f %f %f %f %f\n"
          , txn_id
          , work_queue_cnt
          , (double) timespan_short / BILLION
          , (double) work_queue_time / BILLION
          , (double) msg_queue_time / BILLION
          , (double) cc_block_time / BILLION
          , (double) cc_time / BILLION
          , (double) process_time / BILLION
          );
   /*
  PRINT_LATENCY("lat_l %ld %ld %ld %f %f %f %f %f %f %f\n"
          , txn_id
          , total_work_queue_cnt
          , abort_cnt
          , (double) timespan_long / BILLION
          , (double) total_work_queue_time / BILLION
          , (double) total_msg_queue_time / BILLION
          , (double) total_cc_block_time / BILLION
          , (double) total_cc_time / BILLION
          , (double) total_process_time / BILLION
          , (double) total_abort_time / BILLION
          );
          */
  }
  else {
    PRINT_LATENCY("lat_rs %ld %ld %f %f %f %f %f %f\n"
          , txn_id
          , work_queue_cnt
          , (double) timespan_short / BILLION
          , (double) total_work_queue_time / BILLION
          , (double) total_msg_queue_time / BILLION
          , (double) total_cc_block_time / BILLION
          , (double) total_cc_time / BILLION
          , (double) total_process_time / BILLION
          );
  }
  /*
  if (!IS_LOCAL(txn_id) || timespan_short < timespan_long) {
    // latency from most recent start or restart of transaction
    PRINT_LATENCY("lat_s %ld %ld %f %f %f %f %f %f\n"
          , txn_id
          , work_queue_cnt
          , (double) timespan_short / BILLION
          , (double) work_queue_time / BILLION
          , (double) msg_queue_time / BILLION
          , (double) cc_block_time / BILLION
          , (double) cc_time / BILLION
          , (double) process_time / BILLION
          );
  }
  */
#endif

  if (!IS_LOCAL(txn_id)) {
      return;
  }

  INC_STATS(thd_id,txn_total_process_time,total_process_time);
  INC_STATS(thd_id,txn_process_time,process_time);
  INC_STATS(thd_id,txn_total_local_wait_time,total_local_wait_time);
  INC_STATS(thd_id,txn_local_wait_time,local_wait_time);
  INC_STATS(thd_id,txn_total_remote_wait_time,total_remote_wait_time);
  INC_STATS(thd_id,txn_remote_wait_time,remote_wait_time);
  INC_STATS(thd_id,txn_total_twopc_time,total_twopc_time);
  INC_STATS(thd_id,txn_twopc_time,twopc_time);
  if(write_cnt > 0) {
    INC_STATS(thd_id,txn_write_cnt,1);
  }
  if(abort_cnt > 0) {
    INC_STATS(thd_id,unique_txn_abort_cnt,1);
  }

}


void Transaction::init() {
  timestamp = UINT64_MAX;
  start_timestamp = UINT64_MAX;
  end_timestamp = UINT64_MAX;
  txn_id = UINT64_MAX;
  batch_id = UINT64_MAX;
  waitting_row = NULL;
  DEBUG_M("Transaction::init array insert_rows\n");
  insert_rows.init(g_max_items_per_txn + 10); 
  DEBUG_M("Transaction::reset array accesses\n");
  accesses.init(MAX_ROW_PER_TXN);  

  reset(0);
}

void Transaction::reset(uint64_t thd_id) {
  timestamp = UINT64_MAX;
  waitting_row = nullptr;
  release_accesses(thd_id);
  accesses.clear();
  //release_inserts(thd_id);
  insert_rows.clear();  
  write_cnt = 0;
  row_cnt = 0;
  twopc_state = START;
  rc = RCOK;
}

void Transaction::release_accesses(uint64_t thd_id) {
  for(uint64_t i = 0; i < accesses.size(); i++) {
    access_pool.put(thd_id,accesses[i]);
  }
}

void Transaction::release_inserts(uint64_t thd_id) {
  for(uint64_t i = 0; i < insert_rows.size(); i++) {
    row_t * row = insert_rows[i];
#if CC_ALG != MAAT && CC_ALG != OCC
    DEBUG_M("TxnManager::cleanup row->manager free\n");
    mem_allocator.free(row->manager, 0);
#endif
    row->free_row();
    DEBUG_M("Transaction::release insert_rows free\n")
    row_pool.put(thd_id,row);
  }
}

void Transaction::release(uint64_t thd_id) {
  DEBUG("Transaction release\n");
  release_accesses(thd_id);
  DEBUG_M("Transaction::release array accesses free\n")
  accesses.release();
  release_inserts(thd_id);
  DEBUG_M("Transaction::release array insert_rows free\n")
  insert_rows.release();
}

void TxnManager::init(uint64_t thd_id, Workload * h_wl) {
  uint64_t prof_starttime = get_sys_clock();
  if(!txn)  {
    DEBUG_M("Transaction alloc\n");
    txn_pool.get(thd_id,txn);

  }
  INC_STATS(get_thd_id(),mtx[15],get_sys_clock()-prof_starttime);
  prof_starttime = get_sys_clock();
  //txn->init();
  if(!query) {
    DEBUG_M("TxnManager::init Query alloc\n");
    qry_pool.get(thd_id,query);
  }
  INC_STATS(get_thd_id(),mtx[16],get_sys_clock()-prof_starttime);
  //query->init();
  //reset();
  sem_init(&rsp_mutex, 0, 1);
  return_id = UINT64_MAX;

	this->h_wl = h_wl;
#if CC_ALG == MAAT
  uncommitted_writes = new std::set<uint64_t>();
  uncommitted_writes_y = new std::set<uint64_t>();
  uncommitted_reads = new std::set<uint64_t>();
#endif
#if CC_ALG == CALVIN
  phase = CALVIN_RW_ANALYSIS;
  locking_done = false;
  calvin_locked_rows.init(MAX_ROW_PER_TXN);
#endif
  
  txn_ready = true;
  twopl_wait_start = 0;
  prepare_responders.clear(); finish_responders.clear(); expected_participants.clear();
  assert(relay_reservations.empty()); relay_keep_locks = false;
  relay_source = relay_target = 0; relay_peer = UINT64_MAX; relay_snapshot = 0;
  remus_shadow_pending = remus_shadow_validated = false;
  relay_destination = false; relay_reconcile_wait = false; relay_read_snapshot = relay_gate_wait_start = relay_admission_ns = 0;
  relay_logical_snapshot=0; relay_publication_marked=false; relay_read_images.clear();
  migration_registered = false;
  migration_part = -1;

  txn_stats.init();
}

// reset after abort
void TxnManager::reset() {
	lock_ready = false;
  lock_ready_cnt = 0;
  locking_done = true;
	ready_part = 0;
  rsp_cnt = 0;
  aborted = false;
  return_id = UINT64_MAX;
  twopl_wait_start = 0;
  prepare_responders.clear(); finish_responders.clear(); expected_participants.clear();
  assert(relay_reservations.empty()); relay_keep_locks = false;
  relay_source = relay_target = 0; relay_peer = UINT64_MAX; relay_snapshot = 0;
  remus_shadow_pending = remus_shadow_validated = false;
  relay_destination = false; relay_reconcile_wait = false; relay_read_snapshot = relay_gate_wait_start = relay_admission_ns = 0;
  relay_logical_snapshot=0; relay_publication_marked=false; relay_read_images.clear();
  migration_registered = false;
  migration_part = -1;

  //ready = true;

  // MaaT
  greatest_write_timestamp = 0;
  greatest_read_timestamp = 0;
  commit_timestamp = 0;
#if CC_ALG == MAAT
  uncommitted_writes->clear();
  uncommitted_writes_y->clear();
  uncommitted_reads->clear();
#endif

#if CC_ALG == CALVIN
  phase = CALVIN_RW_ANALYSIS;
  locking_done = false;
  calvin_locked_rows.clear();
#endif

  assert(txn);
  assert(query);
  query->partitions_touched.clear();
  txn->reset(get_thd_id());

  // Stats
  txn_stats.reset();

}

void
TxnManager::release() {
  uint64_t prof_starttime = get_sys_clock();
  qry_pool.put(get_thd_id(),query);
  INC_STATS(get_thd_id(),mtx[0],get_sys_clock()-prof_starttime);
  query = NULL;
  prof_starttime = get_sys_clock();
  txn_pool.put(get_thd_id(),txn);
  INC_STATS(get_thd_id(),mtx[1],get_sys_clock()-prof_starttime);
  txn = NULL;

#if CC_ALG == MAAT
  delete uncommitted_writes;
  delete uncommitted_writes_y;
  delete uncommitted_reads;
#endif
#if CC_ALG == CALVIN
  calvin_locked_rows.release();
#endif
  txn_ready = true;
}

void TxnManager::reset_query() {
#if WORKLOAD == YCSB
  ((YCSBQuery*)query)->reset();
#elif WORKLOAD == TPCC
  ((TPCCQuery*)query)->reset();
#elif WORKLOAD == PPS
  ((PPSQuery*)query)->reset();
#endif
}

RC TxnManager::commit() {
#if CC_ALG == MVCC2PL
  std::lock_guard<std::recursive_mutex> visibility_guard(glob_manager.visibility_mutex);
  if (get_commit_timestamp() == 0) {
    set_commit_timestamp(stable_clock::enabled() ? stable_clock::reserve_commit(get_txn_id(),get_timestamp()) : glob_manager.get_ts(get_thd_id()));
  }
#endif
  attempt_trace::finish(*this,true);
  if (relay_source || relay_target)
    printf("RELAY_EVENT commit txn=%lu snapshot=%lu commit_ts=%lu source=%u target=%u node=%u time_ns=%lu\n",
           get_txn_id(), get_timestamp(), get_commit_timestamp(), relay_source, relay_target,
           g_node_id, get_sys_clock());
  if (getenv("RELAY_OPERATION_TRACE"))
    printf("RELAY_OUTCOME txn=%lu snapshot=%lu result=commit node=%u time_ns=%lu\n",
           get_txn_id(), get_timestamp(), g_node_id, get_sys_clock());
  DEBUG("Commit %ld\n",get_txn_id());
  std::vector<std::pair<row_t *, std::string>> relay_expected;
#if CC_ALG == MVCC2PL
  if (relay_target || getenv("RELAY_OPERATION_TRACE")) {
    for (uint64_t i = 0; i < txn->accesses.size(); ++i) {
      auto * a = txn->accesses[i];
      if (a->type == WR)
        relay_expected.push_back({a->orig_row, std::string(a->data->get_data(), a->data->get_tuple_size())});
    }
  }
#endif
  migration_manager.capture_commit(get_thd_id(), this);
  release_locks(RCOK);
#if CC_ALG == MVCC2PL
  if (relay_target || getenv("RELAY_OPERATION_TRACE")) {
    for (const auto & expected : relay_expected) {
      std::string actual(expected.second.size(), '\0');
      expected.first->manager->copy_committed(&actual[0], get_commit_timestamp());
      assert(actual == expected.second);
      if (getenv("RELAY_OPERATION_TRACE")) {
        const char * table = expected.first->get_table_name();
        const char * fields[] = {"W_YTD", "D_YTD", "C_BALANCE", "C_YTD_PAYMENT", "C_PAYMENT_CNT"};
        for (const char * field : fields) {
          if ((field[0] == 'W' && strcmp(table, "WAREHOUSE")) ||
              (field[0] == 'D' && strcmp(table, "DISTRICT")) ||
              (field[0] == 'C' && strcmp(table, "CUSTOMER"))) continue;
          auto * schema = expected.first->get_schema();
          auto column = schema->get_field_id(field); double value;
          assert(schema->get_field_size(column) == sizeof(value));
          if (!strcmp(field, "C_PAYMENT_CNT")) {
            uint64_t count;
            memcpy(&count, actual.data() + schema->get_field_index(column), sizeof(count));
            value = static_cast<double>(count);
          } else {
            memcpy(&value, actual.data() + schema->get_field_index(column), sizeof(value));
          }
          printf("RELAY_PUBLISHED txn=%lu snapshot=%lu commit_ts=%lu table=%s key=%lu field=%s value=%.17g node=%u\n",
                 get_txn_id(), get_timestamp(), get_commit_timestamp(), table,
                 expected.first->get_primary_key(), field, value, g_node_id);
        }
      }
    }
    if (relay_target) printf("RELAY_EVENT writes_verified txn=%lu snapshot=%lu rows=%zu node=%u time_ns=%lu\n",
           get_txn_id(), get_timestamp(), relay_expected.size(), g_node_id, get_sys_clock());
  }
#endif
  if (stable_clock::enabled())
    printf("RELAY_LOCAL_PUBLISHED txn=%lu attempt=%lu commit_ts=%lu node=%u time_ns=%lu\n",
           get_txn_id(),get_timestamp(),get_commit_timestamp(),g_node_id,get_sys_clock());
  migration_manager.notify_source_finished(this);
  if (relay_target && getenv("RELAY_INHERIT_WAIT"))
    glob_manager.lock_manager.retire_inherited_attempt(get_thd_id(),get_txn_id(),get_timestamp());
  migration_manager.unregister_txn(this, true);
#if CC_ALG == MAAT
  time_table.release(get_thd_id(),get_txn_id());
#endif
  commit_stats();
#if LOGGING
    LogRecord * record = logger.createRecord(get_txn_id(),L_NOTIFY,0,0);
    if(g_repl_cnt > 0) {
      msg_queue.enqueue(get_thd_id(),Message::create_message(record,LOG_MSG),g_node_id + g_node_cnt + g_client_node_cnt); 
    }
  logger.enqueueRecord(record);
  return WAIT;
#endif
  glob_manager.removeTxn(get_txn_id());
  return Commit;
}

RC TxnManager::abort() {
  std::lock_guard<std::recursive_mutex> visibility(glob_manager.visibility_mutex);
  if(aborted)
    return Abort;
  attempt_trace::finish(*this,false);
  DEBUG("Abort %ld\n",get_txn_id());
  INC_STATS(get_thd_id(),total_txn_abort_cnt,1);
  txn_stats.abort_cnt++;
  if(IS_LOCAL(get_txn_id())) {
    INC_STATS(get_thd_id(), local_txn_abort_cnt, 1);
    runtime_monitor.note_txn_abort(true);
  } else {
    INC_STATS(get_thd_id(), remote_txn_abort_cnt, 1);
    runtime_monitor.note_txn_abort(false);
    txn_stats.abort_stats(get_thd_id());
  }

  if (getenv("RELAY_OPERATION_TRACE"))
    printf("RELAY_OUTCOME txn=%lu snapshot=%lu result=abort node=%u time_ns=%lu\n",
           get_txn_id(), get_timestamp(), g_node_id, get_sys_clock());
  aborted = true;
  release_locks(Abort);
  migration_manager.notify_source_finished(this);
  if (relay_target && getenv("RELAY_INHERIT_WAIT"))
    glob_manager.lock_manager.retire_inherited_attempt(get_thd_id(),get_txn_id(),get_timestamp());
  migration_manager.unregister_txn(this, false);
  glob_manager.removeTxn(get_txn_id()); 
#if CC_ALG == MAAT
  //assert(time_table.get_state(get_txn_id()) == MAAT_ABORTED);
  time_table.release(get_thd_id(),get_txn_id());
#endif

  uint64_t timespan = get_sys_clock() - txn_stats.restart_starttime;
  if (IS_LOCAL(get_txn_id()) && warmup_done) {
      INC_STATS_ARR(get_thd_id(),start_abort_commit_latency, timespan);
  }
  /*
  // latency from most recent start or restart of transaction
  PRINT_LATENCY("lat_s %ld %ld 0 %f %f %f %f %f %f 0.0\n"
          , get_txn_id()
          , txn_stats.work_queue_cnt
          , (double) timespan / BILLION
          , (double) txn_stats.work_queue_time / BILLION
          , (double) txn_stats.msg_queue_time / BILLION
          , (double) txn_stats.cc_block_time / BILLION
          , (double) txn_stats.cc_time / BILLION
          , (double) txn_stats.process_time / BILLION
          );
          */
  //commit_stats();
  return Abort;
}

RC TxnManager::start_abort() {
  txn->rc = Abort;
  DEBUG("%ld start_abort\n",get_txn_id());
  if(query->partitions_touched.size() > 1) {
    send_finish_messages();
    abort();
    return Abort;
  } 
  return abort();
}

RC TxnManager::start_commit() {
  std::lock_guard<std::recursive_mutex> decision_guard(glob_manager.visibility_mutex);
  RC rc = RCOK;
  if (migration_manager.prepare_remus_shadow(this)) return WAIT_REM;
  if (relay_destination && migration_manager.destination_gate_closed()) {
    if (!relay_gate_wait_start) {
      relay_gate_wait_start = get_sys_clock();
      printf("RELAY_GATE wait txn=%lu snapshot=%lu read_snapshot=%lu node=%u time_ns=%lu\n",
             get_txn_id(), get_timestamp(), get_snapshot_timestamp(), g_node_id, relay_gate_wait_start);
    }
    work_queue.enqueue(get_thd_id(), Message::create_message(this, RELAY_GATE_CHECK), false);
    set_rc(WAIT_REM); return WAIT_REM;
  }
  if (relay_destination) {
    set_rc(RCOK);
    printf("RELAY_GATE validate txn=%lu snapshot=%lu read_snapshot=%lu wait_ns=%lu node=%u time_ns=%lu\n",
           get_txn_id(), get_timestamp(), get_snapshot_timestamp(),
           relay_gate_wait_start ? get_sys_clock() - relay_gate_wait_start : 0, g_node_id, get_sys_clock());
  }
  DEBUG("%ld start_commit RO?%d\n",get_txn_id(),query->readonly());
  if(is_multi_part()) {
    if(!query->readonly() || CC_ALG == OCC || CC_ALG == MAAT || CC_ALG == MVCC2PL) {
      // send prepare messages
      send_prepare_messages();
      rc = WAIT_REM;
    } else {
      send_finish_messages();
      rsp_cnt = 0;
      rc = commit();
    }
  } else { // is not multi-part
    rc = validate();
    if(rc == RCOK)
      rc = commit();
    else if(rc != WAIT_REM)
      start_abort();
  }
  return rc;
}

void TxnManager::send_prepare_messages() {
  expected_participants.clear(); prepare_responders.clear();
  for(uint64_t i=0;i<query->partitions_touched.size();++i) {
    uint64_t node=GET_NODE_ID(query->partitions_touched[i]); if(node!=g_node_id) expected_participants.insert(node);
  }
  rsp_cnt=expected_participants.size();
  DEBUG("%ld Send PREPARE messages to %d\n",get_txn_id(),rsp_cnt);
  for (auto node : expected_participants) {
    if (remus_shadow_pending && node == relay_peer) continue; // prepare travels with the writes
    msg_queue.enqueue(get_thd_id(),Message::create_message(this,RPREPARE),node);
  }
}

void TxnManager::send_finish_messages() {
#if CC_ALG == MVCC2PL
  if (get_rc() != Abort && get_commit_timestamp() == 0) {
    set_commit_timestamp(stable_clock::enabled() ? stable_clock::reserve_commit(get_txn_id(),get_timestamp()) : glob_manager.get_ts(get_thd_id()));
  }
#endif
  expected_participants.clear(); finish_responders.clear();
  for(uint64_t i=0;i<query->partitions_touched.size();++i) {
    uint64_t node=GET_NODE_ID(query->partitions_touched[i]); if(node!=g_node_id) expected_participants.insert(node);
  }
  rsp_cnt=expected_participants.size();
  assert(IS_LOCAL(get_txn_id()));
  for(auto node:expected_participants)
    msg_queue.enqueue(get_thd_id(),Message::create_message(this,RFIN),node);
}

int TxnManager::received_response(RC rc) {
  assert(txn->rc == RCOK || txn->rc == Abort);
  if(txn->rc == RCOK)
    txn->rc = rc;
#if CC_ALG == CALVIN
  ++rsp_cnt;
#else
  --rsp_cnt;
#endif
  return rsp_cnt;
}

bool TxnManager::waiting_for_response() {
  return rsp_cnt > 0;
}

bool TxnManager::is_multi_part() {
  return query->partitions_touched.size() > 1;
  //return query->partitions.size() > 1;
}

void TxnManager::commit_stats() {
    uint64_t commit_time = get_sys_clock();
    uint64_t timespan_short = commit_time - txn_stats.restart_starttime;
    uint64_t timespan_long  = commit_time - txn_stats.starttime;
    INC_STATS(get_thd_id(),total_txn_commit_cnt,1);

    if(!IS_LOCAL(get_txn_id()) && CC_ALG != CALVIN) {
      INC_STATS(get_thd_id(),remote_txn_commit_cnt,1);
      runtime_monitor.note_txn_commit(false);
      txn_stats.commit_stats(get_thd_id(),get_txn_id(),get_batch_id(), timespan_long, timespan_short);
      return;
    }


    INC_STATS(get_thd_id(),txn_cnt,1);
    INC_STATS(get_thd_id(),local_txn_commit_cnt,1);
    runtime_monitor.note_txn_commit(true);
    INC_STATS(get_thd_id(), txn_run_time, timespan_long);
    if(query->partitions_touched.size() > 1) {
      INC_STATS(get_thd_id(),multi_part_txn_cnt,1);
      INC_STATS(get_thd_id(),multi_part_txn_run_time,timespan_long);
    } else {
      INC_STATS(get_thd_id(),single_part_txn_cnt,1);
      INC_STATS(get_thd_id(),single_part_txn_run_time,timespan_long);
    }
    /*if(cflt) {
      INC_STATS(get_thd_id(),cflt_cnt_txn,1);
    }*/
    txn_stats.commit_stats(get_thd_id(),get_txn_id(),get_batch_id(),timespan_long, timespan_short);
  #if CC_ALG == CALVIN
    return;
  #endif

    INC_STATS_ARR(get_thd_id(),start_abort_commit_latency, timespan_short);
    INC_STATS_ARR(get_thd_id(),last_start_commit_latency, timespan_short);
    INC_STATS_ARR(get_thd_id(),first_start_commit_latency, timespan_long);

    assert(query->partitions_touched.size() > 0);
    INC_STATS(get_thd_id(),parts_touched,query->partitions_touched.size());
    INC_STATS(get_thd_id(),part_cnt[query->partitions_touched.size()-1],1);
    for(uint64_t i = 0 ; i < query->partitions_touched.size(); i++) {
        INC_STATS(get_thd_id(),part_acc[query->partitions_touched[i]],1);
    }
}

void TxnManager::register_thread(Thread * h_thd) {
  this->h_thd = h_thd;
#if CC_ALG == HSTORE || CC_ALG == HSTORE_SPEC
  this->active_part = GET_PART_ID_FROM_IDX(get_thd_id());
#endif
}

void TxnManager::set_txn_id(txnid_t txn_id) {
	txn->txn_id = txn_id;
}

txnid_t TxnManager::get_txn_id() {
	return txn->txn_id;
}

Workload * TxnManager::get_wl() {
	return h_wl;
}

uint64_t TxnManager::get_thd_id() {
  if(h_thd)
    return h_thd->get_thd_id();
  else
    return 0;
}

BaseQuery * TxnManager::get_query() {
	return query;
}
void TxnManager::set_query(BaseQuery * qry) {
	query = qry;
}

void TxnManager::set_timestamp(ts_t timestamp) {
	txn->timestamp = timestamp;
}

ts_t TxnManager::get_timestamp() {
	return txn->timestamp;
}

void TxnManager::set_start_timestamp(uint64_t start_timestamp) {
	txn->start_timestamp = start_timestamp;
}

ts_t TxnManager::get_start_timestamp() {
	return txn->start_timestamp;
}

uint64_t TxnManager::incr_lr() {
  //ATOM_ADD(this->rsp_cnt,i);
  uint64_t result;
  sem_wait(&rsp_mutex);
  result = ++this->lock_ready_cnt;
  sem_post(&rsp_mutex);
  return result;
}

uint64_t TxnManager::decr_lr() {
  //ATOM_SUB(this->rsp_cnt,i);
  uint64_t result;
  sem_wait(&rsp_mutex);
  result = --this->lock_ready_cnt;
  sem_post(&rsp_mutex);
  return result;
}
uint64_t TxnManager::incr_rsp(int i) {
  //ATOM_ADD(this->rsp_cnt,i);
  uint64_t result;
  sem_wait(&rsp_mutex);
  result = ++this->rsp_cnt;
  sem_post(&rsp_mutex);
  return result;
}

uint64_t TxnManager::decr_rsp(int i) {
  //ATOM_SUB(this->rsp_cnt,i);
  uint64_t result;
  sem_wait(&rsp_mutex);
  result = --this->rsp_cnt;
  sem_post(&rsp_mutex);
  return result;
}

void TxnManager::release_last_row_lock() {
  assert(txn->row_cnt > 0);
  row_t * orig_r = txn->accesses[txn->row_cnt-1]->orig_row;
  access_t type = txn->accesses[txn->row_cnt-1]->type;
  orig_r->return_row(RCOK, type, this, NULL);
  //txn->accesses[txn->row_cnt-1]->orig_row = NULL;
}

// 如果传过来的rc为abort，而且是mvcc的情况下，那么是不会做任何操作的（type改为XP)
void TxnManager::cleanup_row(RC rc, uint64_t rid) {
    access_t type = txn->accesses[rid]->type;
    if (type == WR && rc == Abort && CC_ALG != MAAT) {
        type = XP;
    }
    // Handle calvin elsewhere
//  释放锁
#if CC_ALG == MVCC2PL
  row_t* orig_r = txn->accesses[rid]->orig_row; 

    // 如果是中止，需要撤回原来的版本；如果是提交，需要触碰写集将行设置为提交（读操作无需触碰)
    // txn->accesses[rid]->orig_row->manager->rollbackVersion(this);
  orig_r->return_row(rc, type, this, NULL);

  if (txn->accesses[rid]->type != WR && txn->accesses[rid]->data &&
      txn->accesses[rid]->data != orig_r) {
    txn->accesses[rid]->data->free_row();
    mem_allocator.free(txn->accesses[rid]->data, sizeof(row_t));
  }

  // 解锁
  string table_name = orig_r->get_table_name();
  if (txn->accesses[rid]->type == WR) {
    if (relay_keep_locks) relay_reservations.push_back(orig_r);
    else glob_manager.lock_manager.unlockRow(this, orig_r->get_primary_key(), table_name);
  }
  

#elif CC_ALG != CALVIN
#if ISOLATION_LEVEL != READ_UNCOMMITTED
    row_t * orig_r = txn->accesses[rid]->orig_row;
    //  mvcc事务回滚不做任何动作？
    if (ROLL_BACK && type == XP &&
                (CC_ALG == DL_DETECT ||
                CC_ALG == NO_WAIT ||
                CC_ALG == WAIT_DIE ||
      CC_ALG == HSTORE ||
      CC_ALG == HSTORE_SPEC
      ))
    {
        orig_r->return_row(rc,type, this, txn->accesses[rid]->orig_data);
    } else {
      //  事务提交mvcc插入写版本，没有原row的删除
#if ISOLATION_LEVEL == READ_COMMITTED
        if(type == WR) {
          orig_r->return_row(rc,type, this, txn->accesses[rid]->data);
        }
#else
        orig_r->return_row(rc,type, this, txn->accesses[rid]->data);
#endif
    }
#endif

#if ROLL_BACK && (CC_ALG == NO_WAIT || CC_ALG == WAIT_DIE || CC_ALG == HSTORE || CC_ALG == HSTORE_SPEC)
    if (type == WR) {
        //printf("free 10 %ld\n",get_txn_id());
              txn->accesses[rid]->orig_data->free_row();
        DEBUG_M("TxnManager::cleanup row_t free\n");
        row_pool.put(get_thd_id(),txn->accesses[rid]->orig_data);
        if(rc == RCOK) {
            INC_STATS(get_thd_id(),record_write_cnt,1);
            ++txn_stats.write_cnt;
        }
    }
#endif


#endif
    txn->accesses[rid]->data = NULL;

}

void TxnManager::cleanup(RC rc) {
#if CC_ALG == OCC && MODE == NORMAL_MODE
    occ_man.finish(rc,this);

#endif

    ts_t starttime = get_sys_clock();
    uint64_t row_cnt = txn->accesses.get_count();
    assert(txn->accesses.get_count() == txn->row_cnt);
    //assert((WORKLOAD == YCSB && row_cnt <= g_req_per_query) || (WORKLOAD == TPCC && row_cnt <= g_max_items_per_txn*2 + 3));


    DEBUG("Cleanup %ld %ld\n",get_txn_id(),row_cnt);
	for (int rid = row_cnt - 1; rid >= 0; rid --) {
	    cleanup_row(rc,rid);
	}
	if (rc == Abort) {
	    txn->release_inserts(get_thd_id());
	    txn->insert_rows.clear();
      INC_STATS(get_thd_id(), abort_time, get_sys_clock() - starttime);
	}
}

RC TxnManager::get_lock(row_t * row, access_t type) {
    if (calvin_locked_rows.contains(row)) {
        return RCOK;
    }
    calvin_locked_rows.add(row);
    RC rc = row->get_lock(type, this);
    if(rc == WAIT) {
      INC_STATS(get_thd_id(), txn_wait_cnt, 1);
    }
    return rc;
}

//  @input *row : index查找的原数据位置
//  @input *row_rtn : 通过并发控制判断需要返回的数据真正位置（mvcc的版本，ts的拷贝)
//  mvcc :   access->orig_row = row
//           access->orig_data = nullptr (事务未终止)
//           access->data = new version  (函数实参row_rtn)
RC TxnManager::get_row(row_t * row, access_t type, row_t *& row_rtn) {
    if (!migration_manager.register_row_access(this, row)) {
      row_rtn = nullptr;
      set_rc(Abort);
      return Abort;
    }
    // Repeated accesses in one stored procedure use the same private version.
    // Creating another version would publish several images at one commit stamp.
    for (uint64_t i=0;i<txn->accesses.size();++i) {
      auto * a=txn->accesses[i];
      if(a->orig_row==row && (a->type==type || a->type==WR)) {
        row_rtn=a->data; remember_relay_read(row,row_rtn); return RCOK;
      }
    }
    uint64_t starttime = get_sys_clock();
    uint64_t timespan;
    RC rc = RCOK;
    DEBUG_M("TxnManager::get_row access alloc\n");
    Access * access;
    access_pool.get(get_thd_id(),access);
    //uint64_t row_cnt = txn->row_cnt;
    //assert(txn->accesses.get_count() - 1 == row_cnt);

    //  更新事务管理器的状态,作用是阻塞事务重新唤醒时仍知道在处理哪个行，然后调用get_row_post_wait
    this->last_row = row;
    this->last_type = type;
    //  这个row是从index中找到的在内存的位置，但是并不一定我们要获取的真正位置，因为如果采用mvcc或ts，需要用拷贝或者版本,access->data才是
    rc = row->get_row(type, this, access->data);
    if (rc == WAIT) {  //  这个是自己加的，确保不动到之前的设置
      set_rc(WAIT);  // 还是一样，重新运行(worker_thread的处理rtxn_cnt仍为RCOK
      // 阻塞时设置等待的行，作用是在死锁检测终止时，同时也将该行终止
      txn->waitting_row = this->last_row;
    }
    if (rc == Abort || rc == WAIT) {
        set_rc(rc);
        // cout <<" txn_manager_get_row abort";
        row_rtn = NULL;
        
        DEBUG_M("TxnManager::get_row(abort) access free\n");
        access_pool.put(get_thd_id(),access); // 释放掉，下次重新get_row时再获取
        timespan = get_sys_clock() - starttime;
        INC_STATS(get_thd_id(), txn_manager_time, timespan);
        INC_STATS(get_thd_id(), txn_conflict_cnt, 1);

        //cflt = true;
#if DEBUG_TIMELINE
        printf("CONFLICT %ld %ld\n",get_txn_id(),get_sys_clock());
#endif
        return rc;
    }
	access->type = type;
	access->orig_row = row;
#if ROLL_BACK && (CC_ALG == DL_DETECT || CC_ALG == NO_WAIT || CC_ALG == WAIT_DIE || CC_ALG == HSTORE || CC_ALG == HSTORE_SPEC)
	if (type == WR) {
    uint64_t part_id = row->get_part_id();
    DEBUG_M("TxnManager::get_row row_t alloc\n")
    row_pool.get(get_thd_id(),access->orig_data);
    access->orig_data->init(row->get_table(), part_id, 0);
    access->orig_data->copy(row);
    assert(access->orig_data->get_schema() == row->get_schema());

    // ARIES-style physiological logging
#if LOGGING
    //LogRecord * record = logger.createRecord(LRT_UPDATE,L_UPDATE,get_txn_id(),part_id,row->get_table()->get_table_id(),row->get_primary_key());
    LogRecord * record = logger.createRecord(get_txn_id(),L_UPDATE,row->get_table()->get_table_id(),row->get_primary_key());
    if(g_repl_cnt > 0) {
      msg_queue.enqueue(get_thd_id(),Message::create_message(record,LOG_MSG),g_node_id + g_node_cnt + g_client_node_cnt); 
    }
    logger.enqueueRecord(record);
#endif

	}
#endif

	++txn->row_cnt;
	if (type == WR)
		++txn->write_cnt;
  // 如果没有wait或abort才会加到访问数组中
  txn->accesses.add(access);

	timespan = get_sys_clock() - starttime;
	INC_STATS(get_thd_id(), txn_manager_time, timespan);
	row_rtn  = access->data;
  remember_relay_read(row,row_rtn);


  if(CC_ALG == HSTORE || CC_ALG == HSTORE_SPEC || CC_ALG == CALVIN)
    assert(rc == RCOK);
  return rc;
}

RC TxnManager::get_row_post_wait(row_t *& row_rtn) {
  assert(CC_ALG != HSTORE && CC_ALG != HSTORE_SPEC);

	uint64_t starttime = get_sys_clock();
  row_t * row = this->last_row;
  access_t type = this->last_type;
  assert(row != NULL);
  if (!migration_manager.register_row_access(this, row)) {
    row_rtn = nullptr;
    set_rc(Abort);
    return Abort;
  }
  DEBUG_M("TxnManager::get_row_post_wait access alloc\n")
  Access * access;
  access_pool.get(get_thd_id(),access);

  RC rc = row->get_row_post_wait(type,this,access->data);
  if (rc != RCOK) {
    access_pool.put(get_thd_id(), access);
    row_rtn = NULL;
    set_rc(rc);
    return rc;
  }

	access->type = type;
	access->orig_row = row;
#if ROLL_BACK && (CC_ALG == DL_DETECT || CC_ALG == NO_WAIT || CC_ALG == WAIT_DIE)
	if (type == WR) {
	  uint64_t part_id = row->get_part_id();
    //printf("alloc 10 %ld\n",get_txn_id());
    DEBUG_M("TxnManager::get_row_post_wait row_t alloc\n")
    row_pool.get(get_thd_id(),access->orig_data);
		access->orig_data->init(row->get_table(), part_id, 0);
		access->orig_data->copy(row);
	}
#endif

	++txn->row_cnt;
	if (type == WR)
		++txn->write_cnt;
    
  txn->accesses.add(access);
	uint64_t timespan = get_sys_clock() - starttime;
	INC_STATS(get_thd_id(), txn_manager_time, timespan);
	this->last_row_rtn = access->data;
	row_rtn  = access->data;
  remember_relay_read(row,row_rtn);
  return RCOK;
}

void TxnManager::insert_row(row_t * row, table_t * table) {
	if (CC_ALG == HSTORE || CC_ALG == HSTORE_SPEC)
		return;
	assert(txn->insert_rows.size() < MAX_ROW_PER_TXN);
  txn->insert_rows.add(row);
}

itemid_t *
TxnManager::index_read(INDEX * index, idx_key_t key, int part_id) {
	uint64_t starttime = get_sys_clock();

	itemid_t * item;
	index->index_read(key, item, part_id, get_thd_id());

  uint64_t t = get_sys_clock() - starttime;
  INC_STATS(get_thd_id(), txn_index_time, t);
  //txn_time_idx += t;

	return item;
}

itemid_t *
TxnManager::index_read(INDEX * index, idx_key_t key, int part_id, int count) {
	uint64_t starttime = get_sys_clock();

	itemid_t * item;
	index->index_read(key, count, item, part_id);

  uint64_t t = get_sys_clock() - starttime;
  INC_STATS(get_thd_id(), txn_index_time, t);
  //txn_time_idx += t;

	return item;
}


void TxnManager::remember_relay_read(row_t * original, row_t * observed) {
  if(relay_destination && relay_logical_snapshot && observed)
    relay_read_images.emplace(original,std::string(observed->get_data(),observed->get_tuple_size()));
}

RC TxnManager::recertify_destination_snapshot() {
  if(!relay_destination || !relay_logical_snapshot) return RCOK;
  if(relay_logical_snapshot < get_snapshot_timestamp()) return Abort;
  std::lock_guard<std::recursive_mutex> visibility(glob_manager.visibility_mutex);
  for(uint64_t i=0;i<txn->accesses.size();++i)
    if(!relay_read_images.count(txn->accesses[i]->orig_row)) return Abort;
  for(const auto & observed:relay_read_images) {
    std::string expected(observed.second.size(),'\0');
    observed.first->manager->copy_committed(&expected[0],relay_logical_snapshot);
    if(expected!=observed.second) {
      printf("RELAY_SNAPSHOT_CERT rejected txn=%lu attempt=%lu execution_snapshot=%lu logical_snapshot=%lu table=%s key=%lu node=%u\n",
             get_txn_id(),get_timestamp(),get_snapshot_timestamp(),relay_logical_snapshot,
             observed.first->get_table_name(),observed.first->get_primary_key(),g_node_id);
      return Abort;
    }
  }
  printf("RELAY_SNAPSHOT_CERT accepted txn=%lu attempt=%lu execution_snapshot=%lu logical_snapshot=%lu rows=%zu node=%u\n",
         get_txn_id(),get_timestamp(),get_snapshot_timestamp(),relay_logical_snapshot,relay_read_images.size(),g_node_id);
  relay_read_snapshot=relay_logical_snapshot;
  return RCOK;
}

RC TxnManager::validate() {
#if CC_ALG == MVCC2PL
  if (relay_destination) {
    assert(!migration_manager.destination_gate_closed());
    std::vector<CounterDelta> counter_plan;
    if (getenv("RELAY_REGISTERED_COUNTERS") && !getenv("RELAY_DISABLE_COUNTER_MERGE") && semantic_counter_plan(counter_plan)) {
      std::lock_guard<std::recursive_mutex> visibility(glob_manager.visibility_mutex);
      std::vector<row_t *> requested;
      for (uint64_t i=0;i<txn->accesses.size();++i) {
        auto * row=txn->accesses[i]->orig_row; requested.push_back(row);
        if (glob_manager.lock_manager.lockRow(this,LOCK_EX,row->get_primary_key(),row->get_table_name())!=RCOK) {
          // Remove the pending request first so releasing an acquired prefix
          // cannot enqueue a procedure-resume message for this completed body.
          for (auto it=requested.rbegin();it!=requested.rend();++it)
            glob_manager.lock_manager.unlockRow(this,(*it)->get_primary_key(),(*it)->get_table_name());
          relay_reconcile_wait=true;
          work_queue.enqueue(get_thd_id(),Message::create_message(this,RELAY_GATE_CHECK),false);
          set_rc(WAIT_REM); return WAIT_REM;
        }
      }
      relay_reconcile_wait=false;
      std::vector<CounterPreparedRow> prepared; std::vector<CounterEvidence> evidence; uint64_t stale_rows=0;
      if (!prepare_counter_reconciliation(this,counter_plan,prepared,evidence,stale_rows)) {
        printf("RELAY_RECONCILE rejected txn=%lu snapshot=%lu node=%u time_ns=%lu\n",get_txn_id(),get_timestamp(),g_node_id,get_sys_clock());
        return Abort;
      }
      for (auto & r:prepared) r.workspace->set_data(&r.bytes[0]);
      for (const auto & e:evidence)
        printf("RELAY_RECONCILE field txn=%lu snapshot=%lu table=%s key=%lu field=%s before=%.17g delta=%.17g after=%.17g node=%u time_ns=%lu\n",get_txn_id(),get_timestamp(),e.table.c_str(),e.key,e.field.c_str(),e.before,e.delta,e.after,g_node_id,get_sys_clock());
      printf("RELAY_RECONCILE accepted txn=%lu snapshot=%lu rows=%zu fields=%zu stale_rows=%lu node=%u time_ns=%lu\n",get_txn_id(),get_timestamp(),prepared.size(),evidence.size(),stale_rows,g_node_id,get_sys_clock());
      if(relay_logical_snapshot) relay_read_snapshot=relay_logical_snapshot;
      return RCOK;
    }
    if(recertify_destination_snapshot()!=RCOK) return Abort;
    for (uint64_t i = 0; i < txn->accesses.size(); ++i) {
      auto * a = txn->accesses[i]; if (a->type != WR) continue;
      RC rc = glob_manager.lock_manager.lockRow(this, LOCK_EX, a->orig_row->get_primary_key(), a->orig_row->get_table_name());
      if (rc != RCOK) {
        glob_manager.lock_manager.unlockRow(this, a->orig_row->get_primary_key(), a->orig_row->get_table_name());
        printf("RELAY_GATE reject_conflict txn=%lu snapshot=%lu table=%s key=%lu node=%u time_ns=%lu\n",
               get_txn_id(), get_timestamp(), a->orig_row->get_table_name(), a->orig_row->get_primary_key(), g_node_id, get_sys_clock());
        return Abort;
      }
      if (!a->orig_row->manager->validate_write_snapshot(get_snapshot_timestamp())) {
        printf("RELAY_GATE reject_stale_write txn=%lu snapshot=%lu table=%s key=%lu node=%u time_ns=%lu\n",
               get_txn_id(), get_timestamp(), a->orig_row->get_table_name(), a->orig_row->get_primary_key(), g_node_id, get_sys_clock());
        return Abort;
      }
    }
    return RCOK;
  }
#endif
#if MODE != NORMAL_MODE
  return RCOK;
#endif
  if (CC_ALG != OCC && CC_ALG != MAAT) {
      return RCOK;
  }
  RC rc = RCOK;
  uint64_t starttime = get_sys_clock();
  if(CC_ALG == OCC && rc == RCOK)
    rc = occ_man.validate(this);
  if(CC_ALG == MAAT && rc == RCOK) {
    rc = maat_man.validate(this);
    // Note: home node must be last to validate
    if(IS_LOCAL(get_txn_id()) && rc == RCOK) {
      rc = maat_man.find_bound(this);
    }
  }
  INC_STATS(get_thd_id(),txn_validate_time,get_sys_clock() - starttime);
  return rc;
}

RC
TxnManager::send_remote_reads() {
  assert(CC_ALG == CALVIN);
#if !YCSB_ABORT_MODE && WORKLOAD == YCSB
  return RCOK;
#endif
  assert(query->active_nodes.size() == g_node_cnt);
  for(uint64_t i = 0; i < query->active_nodes.size(); i++) {
    if(i == g_node_id)
      continue;
    if(query->active_nodes[i] == 1) {
      DEBUG("(%ld,%ld) send_remote_read to %ld\n",get_txn_id(),get_batch_id(),i);
      msg_queue.enqueue(get_thd_id(),Message::create_message(this,RFWD),i);
    }
  }
  return RCOK;

}

bool TxnManager::calvin_exec_phase_done() {
  bool ready =  (phase == CALVIN_DONE) && (get_rc() != WAIT);
  if(ready) {
    DEBUG("(%ld,%ld) calvin exec phase done!\n",txn->txn_id,txn->batch_id);
  }
  return ready;
}

bool TxnManager::calvin_collect_phase_done() {
  bool ready =  (phase == CALVIN_COLLECT_RD) && (get_rsp_cnt() == calvin_expected_rsp_cnt);
  if(ready) {
    DEBUG("(%ld,%ld) calvin collect phase done!\n",txn->txn_id,txn->batch_id);
  }
  return ready;
}

void TxnManager::release_locks(RC rc) {
	uint64_t starttime = get_sys_clock();
  if (txn->waitting_row != NULL) {
    if (relay_keep_locks) relay_reservations.push_back(txn->waitting_row);
    else glob_manager.lock_manager.unlockRow(this, txn->waitting_row->get_primary_key(),txn->waitting_row->get_table_name());
  }
  cleanup(rc);
  if (!relay_keep_locks) {
    for (auto * reserved : relay_reservations)
      glob_manager.lock_manager.unlockRow(this,reserved->get_primary_key(),reserved->get_table_name());
    relay_reservations.clear();
  }

	uint64_t timespan = (get_sys_clock() - starttime);
	INC_STATS(get_thd_id(), txn_cleanup_time,  timespan);
}
