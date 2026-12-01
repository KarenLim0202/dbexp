#ifndef _MIGRATION_MANAGER_H_
#define _MIGRATION_MANAGER_H_

#include "global.h"
#include <unordered_set>
#include <map>
#include <set>
#include <mutex>
#include <atomic>

class Message;
class Workload;
class TxnManager;
class TPCCWorkload;
class BaseQuery;

struct MigrationContext {
  void reset();

  bool active;
  uint64_t migration_id;
  int src_node;
  int dst_node;
  int part_id;
  migration_stage stage;
  bool block_new_transactions;
  bool snapshot_complete;
  bool handoff_requested = false;
  bool handoff_triggered = false;
  bool cutover_complete;
  uint64_t snapshot_ts;
  uint64_t snapshot_rows;
  uint64_t next_lsn;
  uint64_t acked_lsn;
  uint32_t active_txn_cnt;
  uint32_t cutover_pending_txn_cnt;
  uint32_t txn_migration_success_cnt;
  uint32_t txn_migration_fail_cnt;
  uint64_t migration_begin_ts;
  uint64_t snapshot_begin_ts;
  uint64_t snapshot_end_ts;
  uint64_t async_begin_ts;
  uint64_t cutover_begin_ts;
  uint64_t cutover_end_ts;
  std::unordered_set<uint64_t> cutover_tracked_txns;
};

class MigrationManager {
public:
  MigrationManager();

  void init(Workload * wl);
  uint64_t get_part_owner(uint64_t part_id) const;
  void install_route(uint64_t part_id, uint64_t owner);

  bool register_txn(TxnManager * txn);
  bool register_row_access(TxnManager * txn, class row_t * row);
  void unregister_txn(TxnManager * txn, bool committed);
  int handoff_destination(TxnManager * txn, uint64_t & required_lsn);
  bool can_install_handoff(uint64_t required_lsn);
  void trigger_handoff_at_cursor(TxnManager * txn, uint64_t cursor);
  bool destination_gate_closed() const;
  bool destination_continuation_ready(uint64_t part) const;
  void announce_early_admission(uint64_t thd_id);
  void notify_source_finished(TxnManager * txn);
  void capture_commit(uint64_t thd_id, TxnManager * txn);
  bool debug_log_cutover_event(const char * tag, TxnManager * txn) const;
  void debug_log_cutover_progress(const char * tag) const;

  void process_message(uint64_t thd_id, Message * msg);

  bool is_part_blocked(uint64_t part_id) const;
  bool is_part_migrating(uint64_t part_id) const;
  uint64_t current_migration_id() const;
  uint64_t snapshot_timestamp() const;
  void note_snapshot_sent();
  static bool remus_mode();
  static bool squall_mode();
  bool prepare_remus_shadow(TxnManager * txn);
  bool squall_query_ready(class TPCCClientQueryMessage * msg, uint64_t thd_id);
  bool squall_access_ready(class TPCCTxnManager * txn, const char * index, uint64_t key, uint64_t part);
  bool squall_forward_query(class TPCCClientQueryMessage * msg, uint64_t thd_id);
  void squall_background_tick(uint64_t thd_id);
  void squall_defer_query(class TPCCClientQueryMessage * msg);

private:
  bool query_touches_part(BaseQuery * query, uint64_t part_id) const;
  bool should_track_txn(const TxnManager * txn) const;
  bool row_belongs_to_part(const string & table_name, uint64_t row_key,
                           uint64_t part_id) const;
  void collect_cutover_txns(std::vector<uint64_t> & granted_txns,
                            std::vector<uint64_t> & waiting_txns) const;
  void send_barrier(uint64_t thd_id);
  void begin_migration(uint64_t thd_id, uint64_t migration_id, int src_node,
                       int dst_node, int part_id);
  void ship_snapshot(uint64_t thd_id);
  void apply_snapshot_row(class SnapshotMessage * msg);
  void apply_log_row(class LiveMigrationMessage * msg);
  void handle_ack(uint64_t thd_id, class LiveMigrationAckMessage * ack);
  void begin_cutover(uint64_t thd_id);
  void maybe_finish_cutover(uint64_t thd_id);
  void broadcast_route_install(uint64_t thd_id);
  void receive_progress(uint64_t thd_id);
  void send_receive_ack(uint64_t thd_id, migration_stage stage, bool finish);
  TPCCWorkload * tpcc_wl() const;
  uint64_t static_owner(uint64_t part_id) const;

  Workload * _wl;
  mutable pthread_mutex_t _mtx;
  MigrationContext _ctx;
  vector<uint64_t> _part_owner;
  std::map<TxnManager *, std::vector<uint64_t>> _registered_txns;
  struct ReceivedRow { int part; std::string table; uint64_t key; uint64_t version_ts; std::string data; };
  std::mutex _receive_mutex;
  std::map<uint64_t, ReceivedRow> _pending_logs;
  std::map<uint64_t, ReceivedRow> _held_logs;
  std::set<std::tuple<std::string, uint64_t, uint64_t>> _snapshot_keys;
  uint64_t _received_migration = 0;
  uint64_t _expected_snapshot_rows = UINT64_MAX;
  uint64_t _applied_lsn = 0;
  uint64_t _barrier_lsn = UINT64_MAX;
  int _receive_source = 0;
  int _receive_part = 0;
  bool _snapshot_ready = false;
  struct PullChunk {
    std::string table;
    uint64_t first=0,last=0,received=0,expected=UINT64_MAX;
    bool requested=false,sent=false,ready=false,reactive=false;
    std::vector<class row_t *> rows;
    struct IncomingVersion { uint64_t key, stamp; std::string image; };
    std::vector<IncomingVersion> incoming;
  };
  std::recursive_mutex _pull_mutex;
  std::map<uint64_t,PullChunk> _pull_chunks;
  uint64_t _pull_meta_expected=UINT64_MAX,_pull_next_background_ns=0;
  bool _pull_started=false,_pull_directory_ready=false,_pull_complete=false;
  bool _pull_query_progress=false;
  std::atomic<uint64_t> _squall_local_request{0};
  std::map<uint64_t, bool> _source_pulls;
  void squall_send_chunk(uint64_t thd_id, uint64_t id, bool reactive);
  bool squall_contains_local_payment(class TPCCClientQueryMessage * query);
  std::vector<class TPCCClientQueryMessage *> _pull_waiting_queries;
  // H-Store gives one transaction the migrating partition until it completes.
  std::pair<uint64_t, uint64_t> _partition_holder{UINT64_MAX, UINT64_MAX};
  std::vector<class Message *> _partition_waiters;
  uint64_t _blocking_chunk = 0;
  std::vector<class Message *> _range_waiters;
  void squall_start_transfer(uint64_t thd_id);
  void squall_process(uint64_t thd_id,class LiveMigrationMessage * msg);
  void squall_note_row(class SnapshotMessage * msg);
  void squall_check_progress(uint64_t thd_id);
  void squall_request(uint64_t thd_id,uint64_t chunk,bool reactive);
  class LiveMigrationMessage * squall_message(int command);
  bool _early_admission = false;
  uint64_t _early_snapshot = 0;
};

#endif
