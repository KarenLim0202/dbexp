#pragma once
#include <cstdint>
#include <string>
#include <vector>

class TPCCTxnManager;
class TPCCWorkload;
class row_t;

// Native recovery adapter. The caller supplies a closed data image and owns
// admission/2PC coordination. This store is one local, exclusively locked
// metadata domain; it is not a replicated coordinator or a network lease.
namespace durable_handoff {
enum class Phase : uint64_t { Fenced = 1, Installed = 2, Committed = 3, Aborted = 4, Prepared = 5 };
struct Identity {
  uint64_t txn = 0, attempt = 0, migration = 0, source_epoch = 0;
  uint64_t source = 0, target = 0, part = 0;
};
struct Image {
  std::string table;
  uint64_t key = 0, part = 0, timestamp = 0;
  std::string bytes;
};
struct Record {
  Identity id;
  Phase phase = Phase::Fenced;
  uint64_t generation = 0, owner_epoch = 0, sequence = 0;
  uint64_t required_lsn = 0, applied_lsn = 0, commit_ts = 0;
  std::string checkpoint;
  std::vector<Image> history, redo;
};
std::string serialize_record(const Record &);
Record parse_record(const std::string &);
// Fault injection stops the real process; the parent must kill/restart it.
void fault_point(const std::string & name);
std::vector<Image> capture_history(const std::vector<row_t *> & rows);
std::vector<Image> capture_writes(TPCCTxnManager & txn, uint64_t commit_ts);
class Store {
 public:
  explicit Store(const std::string & directory);
  ~Store();
  Store(const Store &) = delete;
  Store & operator=(const Store &) = delete;
  bool exists() const { return present_; }
  const Record & record() const;
  void fence(const Identity &, uint64_t sequence, uint64_t required_lsn,
             uint64_t applied_lsn, const std::string & checkpoint,
             const std::vector<Image> & history);
  bool install(const Identity &, uint64_t expected_epoch);
  bool can_execute(uint64_t node, uint64_t epoch) const;
  bool prepare(const Identity &, uint64_t epoch, uint64_t timestamp,
               const std::vector<Image> & writes);
  bool commit(const Identity &, uint64_t epoch, uint64_t timestamp,
              const std::vector<Image> & writes);
  bool abort(const Identity &);
  // Called before admitting traffic. Undecided continuations retain their
  // original snapshot and private workspace; decisions redo committed images.
  void restore_data(TPCCWorkload &) const;
  void restore_continuation(TPCCTxnManager &, uint64_t expected_epoch) const;
  void replay_commit(TPCCWorkload &) const;
 private:
  std::string directory_;
  int directory_fd_ = -1, lock_fd_ = -1;
  bool present_ = false;
  bool failed_ = false;
  Record record_;
  void save(Record, const char * operation);
};
}
