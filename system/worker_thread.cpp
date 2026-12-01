#include "stable_clock.h"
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

#include "global.h"
#include "manager.h"
#include "thread.h"
#include "worker_thread.h"
#include "txn.h"
#include "wl.h"
#include "query.h"
#include "ycsb_query.h"
#include "tpcc_query.h"
#include "math.h"
#include "helper.h"
#include "msg_thread.h"
#include "msg_queue.h"
#include "work_queue.h"
#include "logger.h"
#include "message.h"
#include "abort_queue.h"
#include "maat.h"
#include "migration_manager.h"
#include "tpcc.h"
#include "tpcc_helper.h"
void WorkerThread::setup() {

	if( get_thd_id() == 0) {
    send_init_done_to_all_nodes();
  }
  _thd_txn_id = 0;

}

void WorkerThread::process(Message * msg) {
  if(txn_man && txn_man->relay_publication_marked && msg->rtype!=RELAY_GATE_CHECK) return;
  RC rc __attribute__ ((unused));

  DEBUG("%ld Processing %ld %d\n",get_thd_id(),msg->get_txn_id(),msg->get_rtype());
  assert(msg->get_rtype() == CL_QRY || msg->get_txn_id() != UINT64_MAX ||
         msg->get_rtype() == SNAPSHOT_MSG || msg->get_rtype() == SNAPSHOT_ACK ||
         msg->get_rtype() == MIGRATION_MSG || msg->get_rtype() == MIGRATION_ACK);
  uint64_t starttime = get_sys_clock();
		switch(msg->get_rtype()) {
    case SQUALL_RESUME:
      txn_man->set_rc(RCOK);
      rc = txn_man->run_txn();
      if (IS_LOCAL(txn_man->get_txn_id())) {
        check_if_done(rc);
      } else if (rc != WAIT && rc != WAIT_REM) {
        txn_man->set_rc(rc);
        msg_queue.enqueue(get_thd_id(), Message::create_message(txn_man, RQRY_RSP), txn_man->return_id);
      }
      break;
    case RELAY_CAPTURE_WAIT:
    case RELAY_GATE_CHECK:
      case RELAY_HANDOFF:
      case RELAY_READY:
      case RELAY_RUN:
        rc = process_relay(msg); break;
			case RPASS:
        //rc = process_rpass(msg);
				break;
			case RPREPARE: 
        rc = process_rprepare(msg);
				break;
			case RFWD:
        rc = process_rfwd(msg);
				break;
			case RQRY:
        rc = process_rqry(msg);
				break;
			case RQRY_CONT:  //  由txn_table的restart_txn创建的消息
        rc = process_rqry_cont(msg);
				break;
			case RQRY_RSP:
        rc = process_rqry_rsp(msg);
				break;
			case RFIN: 
        rc = process_rfin(msg);
				break;
			case RACK_PREP:
        rc = process_rack_prep(msg);
				break;
			case RACK_FIN:
        rc = process_rack_rfin(msg);
				break;
			case RTXN_CONT:  //  由txn_table的restart_txn创建的消息
        rc = process_rtxn_cont(msg);
				break;
      case CL_QRY:
			case RTXN:
#if CC_ALG == CALVIN
        rc = process_calvin_rtxn(msg);
#else
        rc = process_rtxn(msg);
#endif
				break;
			case LOG_FLUSHED:
        rc = process_log_flushed(msg);
				break;
			case LOG_MSG:
        rc = process_log_msg(msg);
				break;
			case LOG_MSG_RSP:
        rc = process_log_msg_rsp(msg);
				break;
      case SNAPSHOT_MSG:
      case SNAPSHOT_ACK:
      case MIGRATION_MSG:
      case MIGRATION_ACK:
        rc = process_migration_msg(msg);
        break;
      case RTXN_ABORT:
        rc = process_abort_msg(msg);
        break;
			default:
        printf("Msg: %d\n",msg->get_rtype());
        fflush(stdout);
				assert(false);
				break;
		}
  uint64_t timespan = get_sys_clock() - starttime;
  INC_STATS(get_thd_id(),worker_process_cnt,1);
  INC_STATS(get_thd_id(),worker_process_time,timespan);
  INC_STATS(get_thd_id(),worker_process_cnt_by_type[msg->rtype],1);
  INC_STATS(get_thd_id(),worker_process_time_by_type[msg->rtype],timespan);
  DEBUG("%ld EndProcessing %d %ld\n",get_thd_id(),msg->get_rtype(),msg->get_txn_id());
}

void WorkerThread::check_if_done(RC rc) {
  if(txn_man->waiting_for_response())
    return;
  if(rc == Commit)
    commit();
  if(rc == Abort)
    abort();
}

void WorkerThread::release_txn_man() {
  txn_table.release_transaction_manager(get_thd_id(),txn_man->get_txn_id(),txn_man->get_batch_id());
  txn_man = NULL;
}

void WorkerThread::calvin_wrapup() {
  txn_man->release_locks(RCOK);
  txn_man->commit_stats();
  DEBUG("(%ld,%ld) calvin ack to %ld\n",txn_man->get_txn_id(),txn_man->get_batch_id(),txn_man->return_id);
  if(txn_man->return_id == g_node_id) {
    work_queue.sequencer_enqueue(_thd_id,Message::create_message(txn_man,CALVIN_ACK));
  } else {
    msg_queue.enqueue(get_thd_id(),Message::create_message(txn_man,CALVIN_ACK),txn_man->return_id);
  }
  release_txn_man();
}

// Can't use txn_man after this function
void WorkerThread::commit() {
  //TxnManager * txn_man = txn_table.get_transaction_manager(txn_id,0);
  //txn_man->release_locks(RCOK);
  //        txn_man->commit_stats();
  assert(txn_man);
  assert(IS_LOCAL(txn_man->get_txn_id()));

  uint64_t timespan = get_sys_clock() - txn_man->txn_stats.starttime;
  DEBUG("COMMIT %ld %f -- %f\n",txn_man->get_txn_id(),simulation->seconds_from_start(get_sys_clock()),(double)timespan/ BILLION);

  // Every local write and every remote finish acknowledgment precedes this
  // publication-frontier update. Client success follows global publication.
  if (stable_clock::enabled()) {
    assert(txn_man->get_commit_timestamp());
    uint64_t visible;
    if(!txn_man->relay_publication_marked) {
      visible=stable_clock::published(txn_man->get_txn_id(),txn_man->get_timestamp(),txn_man->get_commit_timestamp());
      txn_man->relay_publication_marked=true;
    } else visible=stable_clock::snapshot();
    if(visible<txn_man->get_commit_timestamp()) {
      // Requeue instead of blocking all workers needed by earlier 2PC replies.
      work_queue.enqueue(get_thd_id(),Message::create_message(txn_man,RELAY_GATE_CHECK),false);
      return;
    }
    assert(visible>=txn_man->get_commit_timestamp());
    printf("RELAY_PUBLICATION complete txn=%lu attempt=%lu commit_ts=%lu node=%u time_ns=%lu stable=%lu\n",
           txn_man->get_txn_id(),txn_man->get_timestamp(),txn_man->get_commit_timestamp(),g_node_id,get_sys_clock(),visible);
  }
  // Send result back to client
#if !SERVER_GENERATE_QUERIES
  msg_queue.enqueue(get_thd_id(),Message::create_message(txn_man,CL_RSP),txn_man->client_id);
#endif
  // remove txn from pool
  release_txn_man();
  // Do not use txn_man after this

}

void WorkerThread::abort() {

  DEBUG("ABORT %ld -- %f\n",txn_man->get_txn_id(),(double)get_sys_clock() - run_starttime/ BILLION);
  // TODO: TPCC Rollback here
  // This abort is retried internally. Only the final commit completes the
  // client's logical request; an attempt failure must not release its slot.
  ++txn_man->abort_cnt;
  txn_man->reset();
  uint64_t penalty = abort_queue.enqueue(get_thd_id(), txn_man->get_txn_id(),txn_man->get_abort_cnt());
  
  txn_man->txn_stats.total_abort_time += penalty;
  
}

TxnManager * WorkerThread::get_transaction_manager(Message * msg, bool & busy) {
#if CC_ALG == CALVIN
  TxnManager * local_txn_man = txn_table.acquire_transaction_manager(get_thd_id(),msg->get_txn_id(),msg->get_batch_id(),true,busy);
#else
  bool must_exist = msg->get_rtype() == RTXN || msg->get_rtype() == RTXN_CONT ||
                    msg->get_rtype() == RQRY_CONT || msg->get_rtype() == RQRY_RSP ||
                    msg->get_rtype() == RPREPARE || msg->get_rtype() == RFIN ||
                    msg->get_rtype() == RACK_PREP || msg->get_rtype() == RACK_FIN ||
                    msg->get_rtype() == RTXN_ABORT || msg->get_rtype() == RELAY_READY ||
                    msg->get_rtype() == RELAY_RUN || msg->get_rtype() == RELAY_GATE_CHECK ||
                    msg->get_rtype() == RELAY_CAPTURE_WAIT || msg->get_rtype() == SQUALL_RESUME;
  TxnManager * local_txn_man = txn_table.acquire_transaction_manager(
      get_thd_id(), msg->get_txn_id(), 0, !must_exist, busy, msg->attempt_ts);
#endif
  return local_txn_man;
}

RC WorkerThread::run() {
  migration_manager = &::migration_manager;
  tsetup();
  printf("Running WorkerThread %ld\n",_thd_id);

  uint64_t ready_starttime;
  uint64_t idle_starttime = 0;

	while(!simulation->is_done()) {
    txn_man = NULL;
    if (get_thd_id()==0) migration_manager->squall_background_tick(get_thd_id());
    heartbeat();

    progress_stats();

    Message * msg = work_queue.dequeue(get_thd_id());
    
    if(!msg) {
      if(idle_starttime ==0)
        idle_starttime = get_sys_clock();
      continue;
    }

    if(idle_starttime > 0) {
      INC_STATS(_thd_id,worker_idle_time,get_sys_clock() - idle_starttime);
      idle_starttime = 0;
    }

    if (MigrationManager::squall_mode() && msg->rtype==CL_QRY) {
      auto * query_message=static_cast<TPCCClientQueryMessage *>(msg);
      if(migration_manager->squall_forward_query(query_message,get_thd_id()))continue;
      if(!migration_manager->squall_query_ready(query_message,get_thd_id())) {
        migration_manager->squall_defer_query(query_message);continue;
      }
    }
    // Ablation: route requests identically, but defer their execution until
    // the destination gate opens. Do not create/abort a transaction to wait.
    if (getenv("RELAY_DEFER_DESTINATION") && msg->rtype == CL_QRY) {
      static std::mutex deferred_mutex;
      static std::set<uint64_t> deferred_requests;
      auto * query_message = static_cast<TPCCClientQueryMessage *>(msg);
      const bool wait = migration_manager->destination_gate_closed() &&
          migration_manager->is_part_migrating(wh_to_part(query_message->w_id));
      {
        std::lock_guard<std::mutex> guard(deferred_mutex);
        if (wait && deferred_requests.insert(query_message->client_startts).second)
          printf("RELAY_DEFER begin request=%lu node=%u time_ns=%lu\n",
                 query_message->client_startts,g_node_id,get_sys_clock());
        if (!wait && deferred_requests.erase(query_message->client_startts))
          printf("RELAY_DEFER end request=%lu node=%u time_ns=%lu\n",
                 query_message->client_startts,g_node_id,get_sys_clock());
      }
      if (wait) {
        work_queue.enqueue(get_thd_id(),msg,false);
        usleep(1000);
        continue;
      }
    }

    if(msg->rtype != CL_QRY || CC_ALG == CALVIN) {
      bool busy = false;
      txn_man = get_transaction_manager(msg, busy);
      if (!txn_man) {
        if (busy) work_queue.enqueue(get_thd_id(), msg, true);
        else {
          // An abort can overtake a speculative first frame or be retried
          // after retirement. Acknowledge it and prevent late state revival.
          if (msg->rtype==RFIN && static_cast<FinishMessage *>(msg)->rc==Abort) {
            txn_table.retire_attempt(msg->txn_id,msg->attempt_ts);
            auto * ack=static_cast<AckMessage *>(Message::create_message(RACK_FIN));
            ack->txn_id=msg->txn_id; ack->attempt_ts=msg->attempt_ts; ack->rc=Abort;
            msg_queue.enqueue(get_thd_id(),ack,msg->return_node_id);
          }
          Message::release_message(msg);
        }
        continue;
      }
      if (CC_ALG != CALVIN && IS_LOCAL(txn_man->get_txn_id())) {
        if (msg->rtype != RTXN_CONT && ((msg->rtype != RACK_PREP) || (txn_man->get_rsp_cnt() == 1))) {
          txn_man->txn_stats.work_queue_time_short += msg->lat_work_queue_time;
          txn_man->txn_stats.cc_block_time_short += msg->lat_cc_block_time;
          txn_man->txn_stats.cc_time_short += msg->lat_cc_time;
          txn_man->txn_stats.msg_queue_time_short += msg->lat_msg_queue_time;
          txn_man->txn_stats.process_time_short += msg->lat_process_time;
          txn_man->txn_stats.network_time_short += msg->lat_network_time;
        }
      } else {
          txn_man->txn_stats.clear_short();
      }
      if (CC_ALG != CALVIN) {
        txn_man->txn_stats.lat_network_time_start = msg->lat_network_time;
        txn_man->txn_stats.lat_other_time_start = msg->lat_other_time;
      }
      txn_man->txn_stats.msg_queue_time += msg->mq_time;
      txn_man->txn_stats.msg_queue_time_short += msg->mq_time;
      msg->mq_time = 0;
      txn_man->txn_stats.work_queue_time += msg->wq_time;
      txn_man->txn_stats.work_queue_time_short += msg->wq_time;
      //txn_man->txn_stats.network_time += msg->ntwk_time;
      msg->wq_time = 0;
      txn_man->txn_stats.work_queue_cnt += 1;


      // Ownership was acquired while the transaction-table bucket was locked.
      // Lookup followed by a separate CAS races with transaction retirement.
      txn_man->register_thread(this);
      // A retry retains its logical ID but receives a new snapshot/attempt ID.
      // Delayed lock wakeups, aborts, and 2PC replies must not affect that retry.
      if (msg->attempt_ts && msg->rtype != RQRY && msg->rtype != RELAY_HANDOFF &&
          msg->attempt_ts != txn_man->get_timestamp()) {
        txn_man->set_ready(); Message::release_message(msg); txn_man = nullptr;
        continue;
      }
    }

    process(msg);

    ready_starttime = get_sys_clock();
    if(txn_man) {
      bool ready = txn_man->set_ready();
      assert(ready);
    }
    INC_STATS(get_thd_id(),worker_deactivate_txn_time,get_sys_clock() - ready_starttime);

    // delete message
    ready_starttime = get_sys_clock();
#if CC_ALG != CALVIN
    msg->release();
#endif
    INC_STATS(get_thd_id(),worker_release_msg_time,get_sys_clock() - ready_starttime);

	}
  
  printf("FINISH %ld:%ld\n",_node_id,_thd_id);
  fflush(stdout);
  return FINISH;
}

RC WorkerThread::process_rfin(Message * msg) {
  DEBUG("RFIN %ld\n",msg->get_txn_id());
  assert(CC_ALG != CALVIN);

  M_ASSERT_V(!IS_LOCAL(msg->get_txn_id()),"RFIN local: %ld %ld/%d\n",msg->get_txn_id(),msg->get_txn_id()%g_node_cnt,g_node_id);
#if CC_ALG == MAAT || CC_ALG == MVCC2PL
  txn_man->set_commit_timestamp(((FinishMessage*)msg)->commit_timestamp);
#endif

  if(((FinishMessage*)msg)->rc == Abort) {
    txn_man->abort();
    txn_table.retire_attempt(txn_man->get_txn_id(), msg->attempt_ts);
    txn_man->reset();
    txn_man->reset_query();
    Message * ack = Message::create_message(txn_man, RACK_FIN);
    ack->attempt_ts = msg->attempt_ts;
    msg_queue.enqueue(get_thd_id(), ack, GET_NODE_ID(msg->get_txn_id()));
    return Abort;
  } 
  if (stable_clock::enabled() && getenv("RELAY_PUBLICATION_DELAY_US")) {
    printf("RELAY_PUBLICATION delay txn=%lu attempt=%lu commit_ts=%lu node=%u time_ns=%lu\n",
           txn_man->get_txn_id(),txn_man->get_timestamp(),txn_man->get_commit_timestamp(),g_node_id,get_sys_clock());
    usleep(strtoul(getenv("RELAY_PUBLICATION_DELAY_US"),nullptr,10));
  }
  txn_man->commit();
  // Inject a delayed copy of an actual first state frame after the decision.
  // It re-enters the ordinary worker path after this participant is retired.
  if (getenv("RELAY_LATE_FRAME") && txn_man->relay_target) {
    auto * t = static_cast<TPCCTxnManager *>(txn_man);
    auto * delayed = static_cast<RelayHandoffMessage *>(Message::create_message(t, RELAY_HANDOFF));
    delayed->return_node_id = t->relay_peer; delayed->checkpoint = t->relay_initial_checkpoint;
    delayed->sequence = 1; delayed->final_frame = 0;
    printf("RELAY_FAULT late_frame txn=%lu snapshot=%lu node=%u time_ns=%lu\n",
           t->get_txn_id(), t->get_timestamp(), g_node_id, get_sys_clock());
    work_queue.enqueue(get_thd_id(), delayed, false);
  }
  //if(!txn_man->query->readonly() || CC_ALG == OCC)
  if(!((FinishMessage*)msg)->readonly || CC_ALG == MAAT || CC_ALG == OCC || CC_ALG == MVCC2PL)
    msg_queue.enqueue(get_thd_id(),Message::create_message(txn_man,RACK_FIN),GET_NODE_ID(msg->get_txn_id()));
  release_txn_man();

  return RCOK;
}

RC WorkerThread::process_rack_prep(Message * msg) {
  DEBUG("RPREP_ACK %ld\n",msg->get_txn_id());
  migration_manager->debug_log_cutover_event("rack-prep-enter", txn_man);

  RC rc = RCOK;

  if (txn_man->get_rsp_cnt() <= 0) {
    return RCOK;
  }

  if (!txn_man->expected_participants.count(msg->return_node_id) ||
      !txn_man->prepare_responders.insert(msg->return_node_id).second) return RCOK;
  if (txn_man->remus_shadow_pending && msg->return_node_id == txn_man->relay_peer) {
    txn_man->remus_shadow_pending = false;
    txn_man->remus_shadow_validated = static_cast<AckMessage *>(msg)->rc == RCOK;
    printf("REMUS_SHADOW %s txn=%lu snapshot=%lu node=%u time_ns=%lu\n",
           txn_man->remus_shadow_validated ? "validated" : "rejected",
           txn_man->get_txn_id(), txn_man->get_timestamp(), g_node_id, get_sys_clock());
  }
  int responses_left = txn_man->received_response(((AckMessage*)msg)->rc);
  if (responses_left < 0) {
    return RCOK;
  }
#if CC_ALG == MAAT
  // Integrate bounds
  uint64_t lower = ((AckMessage*)msg)->lower;
  uint64_t upper = ((AckMessage*)msg)->upper;
  if(lower > time_table.get_lower(get_thd_id(),msg->get_txn_id())) {
    time_table.set_lower(get_thd_id(),msg->get_txn_id(),lower);
  }
  if(upper < time_table.get_upper(get_thd_id(),msg->get_txn_id())) {
    time_table.set_upper(get_thd_id(),msg->get_txn_id(),upper);
  }
  DEBUG("%ld bound set: [%ld,%ld] -> [%ld,%ld]\n",msg->get_txn_id(),lower,upper,time_table.get_lower(get_thd_id(),msg->get_txn_id()),time_table.get_upper(get_thd_id(),msg->get_txn_id()));
  if(((AckMessage*)msg)->rc != RCOK) {
    time_table.set_state(get_thd_id(),msg->get_txn_id(),MAAT_ABORTED);
  }
#endif
  if(responses_left > 0) 
    return WAIT;

  // Done waiting 
  if(txn_man->get_rc() == RCOK) {
    rc  = txn_man->validate();
  }
  if(rc == Abort || txn_man->get_rc() == Abort) {
    txn_man->txn->rc = Abort;
    rc = Abort;
  }
  txn_man->send_finish_messages();
  if(rc == Abort) {
    txn_man->abort();
  } else {
    txn_man->commit();
  }
  migration_manager->debug_log_cutover_event("rack-prep-finish", txn_man);

  return rc;
}

RC WorkerThread::process_rack_rfin(Message * msg) {
  DEBUG("RFIN_ACK %ld\n",msg->get_txn_id());
  migration_manager->debug_log_cutover_event("rack-fin-enter", txn_man);

  RC rc = RCOK;

  if (txn_man->get_rsp_cnt() <= 0) {
    return RCOK;
  }

  if (!txn_man->expected_participants.count(msg->return_node_id) ||
      !txn_man->finish_responders.insert(msg->return_node_id).second) return RCOK;
  int responses_left = txn_man->received_response(((AckMessage*)msg)->rc);
  if (responses_left < 0) {
    return RCOK;
  }
  if(responses_left > 0) 
    return WAIT;

  // Done waiting 
  txn_man->txn_stats.twopc_time += get_sys_clock() - txn_man->txn_stats.wait_starttime;
  migration_manager->debug_log_cutover_event("rack-fin-ready", txn_man);

  if(txn_man->get_rc() == RCOK) {
    //txn_man->commit();
    commit();
  } else {
    //txn_man->abort();
    abort();
  }
  return rc;
}

RC WorkerThread::process_rqry_rsp(Message * msg) {
  DEBUG("RQRY_RSP %ld\n",msg->get_txn_id());
  assert(IS_LOCAL(msg->get_txn_id()));
  migration_manager->debug_log_cutover_event("rqry-rsp-enter", txn_man);
  if (txn_man->aborted) return RCOK;
  auto * tpcc=static_cast<TPCCTxnManager *>(txn_man);
  auto * payment=static_cast<TPCCQuery *>(txn_man->query);
  if (tpcc->relay_source==2 && payment->txn_type==TPCC_PAYMENT &&
      wh_to_part(payment->w_id)!=wh_to_part(payment->c_w_id)) {
    tpcc->procedure_steps=4;
  }
  txn_man->set_rc(RCOK);  // 在等待回复时设置为WAITREM，收到后先设为RCOK（原状态）
  txn_man->txn_stats.remote_wait_time += get_sys_clock() - txn_man->txn_stats.wait_starttime;

  if(((QueryResponseMessage*)msg)->rc == Abort) {
    migration_manager->debug_log_cutover_event("rqry-rsp-remote-abort", txn_man);
    RC aborted_rc = txn_man->start_abort();
    check_if_done(aborted_rc);
    return Abort;
  }
  glob_manager.setUnblockedTxn(txn_man->get_txn_id());
  RC rc = txn_man->run_txn();
  migration_manager->debug_log_cutover_event("rqry-rsp-after-run", txn_man);
  check_if_done(rc);
  return rc;

}

RC WorkerThread::process_rqry(Message * msg) {
  DEBUG("RQRY %ld\n",msg->get_txn_id());
  M_ASSERT_V(!IS_LOCAL(msg->get_txn_id()),"RQRY local: %ld %ld/%d\n",msg->get_txn_id(),msg->get_txn_id()%g_node_cnt,g_node_id);
  assert(!IS_LOCAL(msg->get_txn_id()));
  RC rc = RCOK;

  msg->copy_to_txn(txn_man);
  if (!migration_manager->register_txn(txn_man)) {
    if (getenv("RELAY_OPERATION_TRACE"))
      printf("RELAY_REMOTE_ADMISSION_REJECT txn=%lu snapshot=%lu node=%u time_ns=%lu\n",
             txn_man->get_txn_id(),txn_man->get_timestamp(),g_node_id,get_sys_clock());
    txn_man->set_rc(Abort);
    rc = txn_man->abort();
    msg_queue.enqueue(get_thd_id(), Message::create_message(txn_man, RQRY_RSP),
                      txn_man->return_id);
    return rc;
  }

#if CC_ALG == MVCC || CC_ALG == MVCC2PL
  txn_table.update_min_ts(get_thd_id(),txn_man->get_txn_id(),0,txn_man->get_timestamp());
#endif
#if CC_ALG == MAAT
          time_table.init(get_thd_id(),txn_man->get_txn_id());
#endif
  // cout << "process_rqry" << msg->get_txn_id() << "txn_man的txn_id" << txn_man->txn->txn_id <<endl;
  rc = txn_man->run_txn();

  // Send response
  if(rc != WAIT && rc != WAIT_REM) {
    // The reply carries the actual execution outcome, including an MVCC
    // conflict returned by get_row before any operation was completed.
    txn_man->set_rc(rc);
    msg_queue.enqueue(get_thd_id(),Message::create_message(txn_man,RQRY_RSP),txn_man->return_id);
    // printf("打印");
  }
  return rc;
}

RC WorkerThread::process_rqry_cont(Message * msg) {
  if (!txn_man->txn->waitting_row) return RCOK;
  DEBUG("RQRY_CONT %ld\n",msg->get_txn_id());
  assert(!IS_LOCAL(msg->get_txn_id()));
  RC rc = RCOK;

  rc = txn_man->run_txn_post_wait();
  if (rc == RCOK) rc = txn_man->run_txn();
  else txn_man->set_rc(rc);

  // Send response
  if(rc != WAIT && rc != WAIT_REM) {
    // The reply carries the actual execution outcome, including an MVCC
    // conflict returned by get_row before any operation was completed.
    txn_man->set_rc(rc);
    msg_queue.enqueue(get_thd_id(),Message::create_message(txn_man,RQRY_RSP),txn_man->return_id);
  }
  return rc;
}


RC WorkerThread::process_rtxn_cont(Message * msg) {
  if (txn_man->relay_source || !txn_man->txn->waitting_row) return RCOK;
  if (getenv("RELAY_INHERIT_WAIT") && static_cast<TPCCTxnManager *>(txn_man)->try_relay_handoff()) return WAIT_REM;
  DEBUG("RTXN_CONT %ld\n",msg->get_txn_id());
  assert(IS_LOCAL(msg->get_txn_id()));

  txn_man->txn_stats.local_wait_time += get_sys_clock() - txn_man->txn_stats.wait_starttime;
  txn_man->set_rc(RCOK); //  阻塞时会设置为WAIT，唤醒后重新设为原状态
  glob_manager.setUnblockedTxn(txn_man->get_txn_id());
  RC rc = txn_man->run_txn_post_wait();
  if (rc == RCOK) rc = txn_man->run_txn();
  else if (rc == Abort) rc = txn_man->start_abort();
  check_if_done(rc);
  return RCOK;
}

RC WorkerThread::process_rprepare(Message * msg) {
  DEBUG("RPREP %ld\n",msg->get_txn_id());
    RC rc = RCOK;

    // Validate transaction
    rc  = txn_man->validate();
    txn_man->set_rc(rc);
    msg_queue.enqueue(get_thd_id(),Message::create_message(txn_man,RACK_PREP),msg->return_node_id);
    // Clean up as soon as abort is possible
    if(rc == Abort) {
      txn_man->abort();
    }

    return rc;
}

uint64_t WorkerThread::get_next_txn_id() {
  uint64_t txn_id = ( get_node_id() + get_thd_id() * g_node_cnt) 
							+ (g_thread_cnt * g_node_cnt * _thd_txn_id);
  ++_thd_txn_id;
  return txn_id;
}

//  处理客户端负载生成的查询，生成事务
RC WorkerThread::process_rtxn(Message * msg) {
        RC rc = RCOK;
        uint64_t txn_id = UINT64_MAX;
        auto assign_attempt = [&]() {
          if (!is_cc_new_timestamp()) return;
          if (stable_clock::enabled()) {
            auto begin=stable_clock::begin(txn_id);
            txn_man->set_timestamp(begin.attempt);
            txn_man->relay_read_snapshot=begin.snapshot;
          } else txn_man->set_timestamp(get_next_ts());
        };
        if(msg->get_rtype() == CL_QRY) {
          // This is a new transaction
          // cout << "收到请求" ;
					// Only set new txn_id when txn first starts
          txn_id = get_next_txn_id();
          msg->txn_id = txn_id;

					// Put txn in txn_table
          txn_man = txn_table.get_transaction_manager(get_thd_id(),txn_id,0);
          txn_man->register_thread(this);  //  这里的注册，似乎意味着该txn与该txn_manager绑定了同个线程
          uint64_t ready_starttime = get_sys_clock();
          bool ready = txn_man->unset_ready();
          INC_STATS(get_thd_id(),worker_activate_txn_time,get_sys_clock() - ready_starttime);
          assert(ready);
					if (CC_ALG == WAIT_DIE) {
            txn_man->set_timestamp(get_next_ts());
          }
          txn_man->txn_stats.starttime = get_sys_clock();
          txn_man->txn_stats.restart_starttime = txn_man->txn_stats.starttime;
          msg->copy_to_txn(txn_man);
          assign_attempt();
          if (!migration_manager->register_txn(txn_man)) {
            txn_man->set_rc(Abort);
            rc = txn_man->start_abort();
            check_if_done(rc);
            return rc;
          }
          DEBUG("START %ld %f %lu\n",txn_man->get_txn_id(),simulation->seconds_from_start(get_sys_clock()),txn_man->txn_stats.starttime);
          INC_STATS(get_thd_id(),local_txn_start_cnt,1);
        } else {
          //  RTXN消息由终止队列创建的，用于让工作线程进行事务终止后的消息统计
            txn_man->txn_stats.restart_starttime = get_sys_clock();
          txn_id = txn_man->get_txn_id();
          assign_attempt();
          if (!migration_manager->register_txn(txn_man)) {
            txn_man->set_rc(Abort);
            rc = txn_man->start_abort();
            check_if_done(rc);
            return rc;
          }
          DEBUG("RESTART %ld %f %lu\n",txn_man->get_txn_id(),simulation->seconds_from_start(get_sys_clock()),txn_man->txn_stats.starttime);
        }
          //  如果是mvcc并发控制，也需要使用时间戳
          // Get new timestamps  
          if(is_cc_new_timestamp()) {
            if (stable_clock::enabled()) {
              printf("RELAY_SNAPSHOT txn=%lu attempt=%lu read_snapshot=%lu node=%u time_ns=%lu\n",
                     txn_id,txn_man->get_timestamp(),txn_man->get_snapshot_timestamp(),g_node_id,get_sys_clock());
            }
					}
if (txn_man->relay_destination)
            printf("RELAY_DESTINATION txn=%lu snapshot=%lu read_snapshot=%lu admitted_ns=%lu node=%u time_ns=%lu\n",
                   txn_man->get_txn_id(), txn_man->get_timestamp(), txn_man->get_snapshot_timestamp(), txn_man->relay_admission_ns, g_node_id, get_sys_clock());
if (getenv("RELAY_OPERATION_TRACE")) {
            auto * q = static_cast<TPCCQuery *>(txn_man->query);
            printf("RELAY_ATTEMPT_BEGIN txn=%lu snapshot=%lu request=%lu warehouse=%lu customer_warehouse=%lu node=%u time_ns=%lu\n",
                   txn_id, txn_man->get_timestamp(), txn_man->client_startts,
                   q->w_id, q->c_w_id, g_node_id, get_sys_clock());
          }
#if CC_ALG == MVCC || CC_ALG == MVCC2PL
          txn_table.update_min_ts(get_thd_id(),txn_id,0,txn_man->get_timestamp());

#endif

#if CC_ALG == OCC
          txn_man->set_start_timestamp(get_next_ts());
#endif
#if CC_ALG == MAAT
          time_table.init(get_thd_id(),txn_man->get_txn_id());
          assert(time_table.get_lower(get_thd_id(),txn_man->get_txn_id()) == 0);
          assert(time_table.get_upper(get_thd_id(),txn_man->get_txn_id()) == UINT64_MAX);
          assert(time_table.get_state(get_thd_id(),txn_man->get_txn_id()) == MAAT_RUNNING);
#endif

    rc = init_phase();
    if(rc != RCOK)
      return rc;
    // Execute transaction
    rc = txn_man->run_txn();
    check_if_done(rc);
    return rc;
}

RC WorkerThread::init_phase() {
  RC rc = RCOK;
  //m_query->part_touched[m_query->part_touched_cnt++] = m_query->part_to_access[0];
  return rc;
}


RC WorkerThread::process_log_msg(Message * msg) {
  assert(ISREPLICA);
  DEBUG("REPLICA PROCESS %ld\n",msg->get_txn_id());
  LogRecord * record = logger.createRecord(&((LogMessage*)msg)->record);
  logger.enqueueRecord(record);
  return RCOK;
}

RC WorkerThread::process_log_msg_rsp(Message * msg) {
  DEBUG("REPLICA RSP %ld\n",msg->get_txn_id());
  txn_man->repl_finished = true; 
  if(txn_man->log_flushed)
    commit();
  return RCOK;
}

RC WorkerThread::process_log_flushed(Message * msg) {
  DEBUG("LOG FLUSHED %ld\n",msg->get_txn_id());
  if(ISREPLICA) {
    msg_queue.enqueue(get_thd_id(),Message::create_message(msg->txn_id,LOG_MSG_RSP),GET_NODE_ID(msg->txn_id)); 
    return RCOK;
  }

  txn_man->log_flushed = true;
  if(g_repl_cnt == 0 || txn_man->repl_finished)
    commit();
  return RCOK; 
}

RC WorkerThread::process_rfwd(Message * msg) {
  DEBUG("RFWD (%ld,%ld)\n",msg->get_txn_id(),msg->get_batch_id());
  txn_man->txn_stats.remote_wait_time += get_sys_clock() - txn_man->txn_stats.wait_starttime;
  assert(CC_ALG == CALVIN);
  int responses_left = txn_man->received_response(((ForwardMessage*)msg)->rc);
  assert(responses_left >=0);
  if(txn_man->calvin_collect_phase_done()) {
    assert(ISSERVERN(txn_man->return_id));
    RC rc = txn_man->run_calvin_txn();
    if(rc == RCOK && txn_man->calvin_exec_phase_done()) {
      calvin_wrapup();
      return RCOK;
    }   
  }
  return WAIT;

}

RC WorkerThread::process_calvin_rtxn(Message * msg) {

  DEBUG("START %ld %f %lu\n",txn_man->get_txn_id(),simulation->seconds_from_start(get_sys_clock()),txn_man->txn_stats.starttime);
  assert(ISSERVERN(txn_man->return_id));
  txn_man->txn_stats.local_wait_time += get_sys_clock() - txn_man->txn_stats.wait_starttime;
  // Execute
  RC rc = txn_man->run_calvin_txn();
  //if((txn_man->phase==6 && rc == RCOK) || txn_man->active_cnt == 0 || txn_man->participant_cnt == 1) {
  if(rc == RCOK && txn_man->calvin_exec_phase_done()) {
    calvin_wrapup();
  }
  return RCOK;

}
// RC WorkerThread::process_snapshot_msg(Message * msg) {
//   SnapshotMessage *snapshot_msg = (SnapshotMessage*) msg;
//   migration_manager->copyRowData()
//   _wl->copyRowData(snapshot_msg->table_name, snapshot_msg->part_id, snapshot_msg->buffer_size, snapshot_msg->tuple_count, snapshot_msg->snapshot_buffer);
  
//   return RCOK;
//   // msg
// }
// RC WorkerThread::process_snapshot_ack(Message * msg) {
//   SnapshotAckMessage * snapshot_ack = (SnapshotAckMessage*) msg;
//   if (snapshot_ack->copy_success) {
//     LiveMigrationAckMessage * msg = (LiveMigrationAckMessage*) Message::create_message(MIGRATION_ACK);
//     msg->finish = true;
//     msg->live_migration_stage = 1;
//     msg->return_node_id = g_node_id;
//     int client_node_id = 2;// 暂时这样写
//     msg_queue.enqueue(get_thd_id(), msg, client_node_id);
//   } else {
//     cout <<"迁移一阶段失败，需要重新启动" << endl;
//   }
//   return RCOK;
// }

RC WorkerThread::process_migration_msg(Message * msg) {
  migration_manager->process_message(get_thd_id(), msg);
  return RCOK;
}

RC WorkerThread::process_abort_msg(Message* msg) {
  if(txn_man->get_commit_timestamp() && txn_man->get_rc()!=Abort) return RCOK;
  // Frozen/moved executors are no longer candidates for a source lock timeout.
  auto * q=static_cast<TPCCQuery *>(txn_man->query);
  bool remaining_participant=txn_man->relay_source==2 && q->txn_type==TPCC_PAYMENT &&
      wh_to_part(q->w_id)!=wh_to_part(q->c_w_id);
  if ((txn_man->relay_source && !remaining_participant) || txn_man->relay_target ||
      (txn_man->get_rc() != WAIT && txn_man->get_rc() != WAIT_REM)) return RCOK;
  if (IS_LOCAL(txn_man->get_txn_id())) {
    RC rc = txn_man->start_abort();
    check_if_done(rc); // Retries the same client request after all finish acknowledgments.
    return rc;
  }
  txn_man->set_rc(Abort);
  txn_man->abort();
  msg_queue.enqueue(get_thd_id(), Message::create_message(txn_man, RQRY_RSP), txn_man->return_id);
  // Retain participant identity until the coordinator's RFIN arrives.
  return Abort;
}

bool WorkerThread::is_cc_new_timestamp() {
  return (CC_ALG == MVCC || CC_ALG == TIMESTAMP || CC_ALG == MVCC2PL);
}

ts_t WorkerThread::get_next_ts() {
	if (g_ts_batch_alloc) {
		if (_curr_ts % g_ts_batch_num == 0) {
			_curr_ts = glob_manager.get_ts(get_thd_id());
			_curr_ts ++;
		} else {
			_curr_ts ++;
		}
		return _curr_ts - 1;
	} else {
		_curr_ts = glob_manager.get_ts(get_thd_id());
		return _curr_ts;
	}
}

RC WorkerThread::process_relay(Message * msg) {
  auto * t = static_cast<TPCCTxnManager *>(txn_man);
  if (msg->rtype == RELAY_CAPTURE_WAIT) {
    if (!t->txn->waitting_row || t->relay_source) return RCOK;
    if (t->try_relay_handoff()) return WAIT_REM;
    RC rc = t->start_abort(); check_if_done(rc); return rc;
  }
  if (msg->rtype == RELAY_GATE_CHECK) {
    if(t->relay_publication_marked) { usleep(1000); commit(); return RCOK; }
    if (migration_manager->destination_gate_closed() || t->relay_reconcile_wait) usleep(1000);
    RC rc = t->start_commit(); check_if_done(rc); return rc;
  }
  if (msg->rtype == RELAY_HANDOFF) {
    assert(!IS_LOCAL(t->get_txn_id()));
    auto * original = static_cast<RelayHandoffMessage *>(msg);
    assert(original->sequence > 0);
    if (t->get_timestamp()==UINT64_MAX) t->set_timestamp(msg->attempt_ts);
    if (t->relay_target && msg->attempt_ts != t->get_timestamp()) return WAIT_REM;
    if (original->sequence <= t->relay_applied_sequence) {
      printf("RELAY_FRAME duplicate txn=%lu snapshot=%lu sequence=%lu node=%u time_ns=%lu\n",
             msg->txn_id, msg->attempt_ts, original->sequence, g_node_id, get_sys_clock());
      if (original->final_frame && t->relay_target == 1)
        msg_queue.enqueue(get_thd_id(), Message::create_message(t, MigrationManager::remus_mode() ? RACK_PREP : RELAY_READY), t->relay_peer);
      return WAIT_REM;
    }
    if (!migration_manager->can_install_handoff(original->required_lsn)) {
      auto * delayed = static_cast<RelayHandoffMessage *>(Message::create_message(RELAY_HANDOFF));
      delayed->txn_id = msg->txn_id; delayed->return_node_id = msg->return_node_id;
      delayed->attempt_ts = msg->attempt_ts;
      delayed->checkpoint = original->checkpoint; delayed->required_lsn = original->required_lsn;
      delayed->sequence = original->sequence; delayed->final_frame = original->final_frame;
      work_queue.enqueue(get_thd_id(), delayed, false); return WAIT_REM;
    }
    if (MigrationManager::remus_mode()) {
      assert(original->sequence == 1 && original->final_frame);
      RC vote = t->prepare_remus_writes(original->checkpoint, msg->return_node_id);
      t->set_rc(vote);
      t->relay_applied_sequence = 1;
      printf("REMUS_SNAPSHOT txn=%lu snapshot=%lu read_snapshot=%lu node=%u time_ns=%lu\n",
             t->get_txn_id(), t->get_timestamp(), t->get_snapshot_timestamp(), g_node_id, get_sys_clock());
      printf("REMUS_SHADOW vote txn=%lu snapshot=%lu prepared=%u rows=%lu node=%u time_ns=%lu\n",
             t->get_txn_id(), t->get_timestamp(), vote == RCOK, t->txn->row_cnt, g_node_id, get_sys_clock());
      msg_queue.enqueue(get_thd_id(), Message::create_message(t, RACK_PREP), msg->return_node_id);
      if (vote != RCOK) t->abort();
      return WAIT_REM;
    }
    if (original->sequence == 1) t->relay_initial_checkpoint = original->checkpoint;
    auto inserted = t->relay_pending_frames.emplace(original->sequence,
        TPCCTxnManager::PendingRelayFrame{original->checkpoint, original->required_lsn, bool(original->final_frame)});
    assert(inserted.second || (inserted.first->second.checkpoint == original->checkpoint &&
                              inserted.first->second.final_frame == bool(original->final_frame)));
    while (true) {
      auto next = t->relay_pending_frames.find(t->relay_applied_sequence + 1);
      if (next == t->relay_pending_frames.end()) break;
      RC rc = t->import_relay_checkpoint(next->second.checkpoint, msg->return_node_id);
      if (rc != RCOK) {
        fprintf(stderr, "RELAY_EVENT install_rejected txn=%lu snapshot=%lu rc=%u node=%u time_ns=%lu\n",
                t->get_txn_id(), t->get_timestamp(), (unsigned)rc, g_node_id, get_sys_clock());
        t->set_rc(Abort); t->abort(); t->relay_pending_frames.clear();
        msg_queue.enqueue(get_thd_id(), Message::create_message(t, RELAY_READY), t->relay_peer);
        return WAIT_REM;
      }
      bool final_frame = next->second.final_frame;
      t->relay_applied_sequence = next->first; t->relay_pending_frames.erase(next);
      printf("RELAY_FRAME applied txn=%lu snapshot=%lu sequence=%lu cursor=%u final=%u node=%u time_ns=%lu\n",
             t->get_txn_id(), t->get_timestamp(), t->relay_applied_sequence, (unsigned)t->state,
             final_frame, g_node_id, get_sys_clock());
      if (final_frame) {
        printf("RELAY_EVENT target_installed txn=%lu snapshot=%lu cursor=%u rows=%lu node=%u time_ns=%lu\n",
             t->get_txn_id(), t->get_timestamp(), (unsigned)t->state, t->txn->row_cnt, g_node_id, get_sys_clock());
        msg_queue.enqueue(get_thd_id(), Message::create_message(t, RELAY_READY), t->relay_peer);
        break;
      }
    }
    return WAIT_REM;
  }
  if (msg->rtype == RELAY_READY) {
    if (t->relay_source == 1 || t->relay_streaming) {
      if (static_cast<AckMessage *>(msg)->rc == Abort) {
        printf("RELAY_EVENT handoff_rejected txn=%lu snapshot=%lu node=%u time_ns=%lu\n",
               t->get_txn_id(), t->get_timestamp(), g_node_id, get_sys_clock());
        t->relay_source = 0;
        RC rc = t->start_abort(); check_if_done(rc); return rc;
      }
      if (t->relay_source != 1) return WAIT_REM;
      t->release_relay_source();
      msg_queue.enqueue(get_thd_id(), Message::create_message(t, RELAY_RUN), t->relay_peer);
    }
    return WAIT_REM;
  }
  if (t->relay_target != 1) return RCOK;
  if (!migration_manager->destination_continuation_ready(t->query->partitions[0])) {
    work_queue.enqueue(get_thd_id(), Message::create_message(t, RELAY_RUN), false);
    return WAIT_REM;
  }
  t->relay_target = 2;
  printf("RELAY_EVENT target_continue txn=%lu snapshot=%lu node=%u time_ns=%lu\n",
         t->get_txn_id(), t->get_timestamp(), g_node_id, get_sys_clock());
  RC rc;
  if (getenv("RELAY_ABORT_MIRROR_HOLDER") && !t->relay_waiting_checkpoint && t->txn->row_cnt>0) {
    printf("RELAY_FAULT abort_holder txn=%lu snapshot=%lu node=%u time_ns=%lu\n",
           t->get_txn_id(),t->get_timestamp(),g_node_id,get_sys_clock());
    rc=Abort;
  } else rc = t->run_txn();
  if (rc != WAIT && rc != WAIT_REM) {
    t->set_rc(rc);
    msg_queue.enqueue(get_thd_id(), Message::create_message(t, RQRY_RSP), t->return_id);
  }
  return rc;
}
