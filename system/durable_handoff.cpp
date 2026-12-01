#include "durable_handoff.h"
#include "tpcc.h"
#include "row_mvcc2pl.h"
#include "table.h"
#include "catalog.h"
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <sys/file.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

namespace durable_handoff {
namespace {
constexpr uint64_t limit = 64 * 1024 * 1024;
void require(bool ok, const char * what) {
  if (!ok) throw std::runtime_error(what);
}
void io(bool ok, const char * what) {
  if (!ok) throw std::runtime_error(std::string(what) + ": " + strerror(errno));
}
struct Codec {
  std::string bytes;
  size_t pos = 0;
  void put(uint64_t v) { for (int i=0;i<8;++i) bytes += char(v >> (8*i)); }
  uint64_t get() {
    require(bytes.size()-pos >= 8, "truncated durable record");
    uint64_t v=0; for(int i=0;i<8;++i) v |= uint64_t(uint8_t(bytes[pos++])) << (8*i);
    return v;
  }
  void put_string(const std::string & s) { put(s.size()); bytes += s; }
  std::string get_string() {
    auto n=get(); require(n <= bytes.size()-pos, "invalid durable string length");
    auto s=bytes.substr(pos,n); pos+=n; return s;
  }
  void put_images(const std::vector<Image> & images) {
    put(images.size());
    for(const auto & i:images) { put_string(i.table); put(i.key); put(i.part); put(i.timestamp); put_string(i.bytes); }
  }
  std::vector<Image> get_images() {
    auto n=get(); require(n <= (bytes.size()-pos)/40, "invalid image count");
    std::vector<Image> out;
    while(n--) { Image i; i.table=get_string(); i.key=get(); i.part=get(); i.timestamp=get(); i.bytes=get_string(); out.push_back(i); }
    return out;
  }
};
uint64_t checksum(const std::string & s) {
  uint64_t h=14695981039346656037ULL;
  for(unsigned char c:s) { h^=c; h*=1099511628211ULL; } return h;
}
void identity(Codec & c, const Identity & i) {
  c.put(i.txn); c.put(i.attempt); c.put(i.migration); c.put(i.source_epoch);
  c.put(i.source); c.put(i.target); c.put(i.part);
}
bool same(const Identity & a, const Identity & b) {
  Codec x,y; identity(x,a); identity(y,b); return x.bytes==y.bytes;
}
std::string encode(const Record & r) {
  Codec c; identity(c,r.id); c.put(uint64_t(r.phase)); c.put(r.generation);
  c.put(r.owner_epoch); c.put(r.sequence); c.put(r.required_lsn); c.put(r.applied_lsn); c.put(r.commit_ts);
  c.put_string(r.checkpoint); c.put_images(r.history); c.put_images(r.redo);
  require(c.bytes.size() <= limit, "durable record too large");
  Codec header; header.put(0x31564f4345524c52ULL); header.put(c.bytes.size()); header.put(checksum(c.bytes));
  return header.bytes+c.bytes;
}
Record decode(const std::string & bytes) {
  Codec c{bytes}; require(c.get()==0x31564f4345524c52ULL,"invalid recovery format");
  auto size=c.get(), hash=c.get(); require(size==bytes.size()-c.pos,"invalid durable record length");
  require(checksum(bytes.substr(c.pos))==hash,"durable checksum mismatch");
  Record r; r.id.txn=c.get(); r.id.attempt=c.get(); r.id.migration=c.get(); r.id.source_epoch=c.get();
  r.id.source=c.get(); r.id.target=c.get(); r.id.part=c.get(); r.phase=Phase(c.get()); r.generation=c.get();
  r.owner_epoch=c.get(); r.sequence=c.get(); r.required_lsn=c.get(); r.applied_lsn=c.get(); r.commit_ts=c.get();
  r.checkpoint=c.get_string(); r.history=c.get_images(); r.redo=c.get_images();
  require(c.pos==bytes.size(),"trailing durable bytes");
  require(uint64_t(r.phase)>=1 && uint64_t(r.phase)<=5 && r.sequence && r.generation,"invalid durable state");
  require(r.applied_lsn>=r.required_lsn,"unclosed data watermark");
  return r;
}
void write_all(int fd, const char * p, size_t n) {
  while(n) { auto k=::write(fd,p,n); if(k<0 && errno==EINTR) continue; io(k>0,"write recovery record"); p+=k; n-=k; }
}
void apply(TPCCWorkload & wl, const Image & i) {
  auto table=wl.tables.find(i.table);
  require(table!=wl.tables.end() && table->second && wl.index_for_table(i.table),"unknown recovery table");
  require(i.bytes.size()==table->second->get_schema()->get_tuple_size(),"recovery tuple size mismatch");
  wl.apply_migrated_row(i.table.c_str(),i.key,i.part,i.bytes.data(),i.bytes.size(),i.timestamp);
}
}
std::string serialize_record(const Record & r) { return encode(r); }
Record parse_record(const std::string & bytes) { return decode(bytes); }
void fault_point(const std::string & name) {
  const char * selected=getenv("RELAY_RECOVERY_STOP");
  if(selected && name==selected) {
    printf("RECOVERY_STOP %s pid=%d\n",name.c_str(),getpid()); fflush(stdout); raise(SIGSTOP);
  }
}
Store::Store(const std::string & directory):directory_(directory) {
  try {
    directory_fd_=open(directory.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC); io(directory_fd_>=0,"open recovery directory");
    lock_fd_=openat(directory_fd_,"lock",O_RDWR|O_CREAT|O_CLOEXEC,0600); io(lock_fd_>=0,"open recovery lock");
    io(flock(lock_fd_,LOCK_EX|LOCK_NB)==0,"recovery domain already owned");
    int fd=openat(directory_fd_,"state",O_RDONLY|O_CLOEXEC);
    if(fd<0 && errno==ENOENT) return;
    io(fd>=0,"open recovery state");
    try {
      struct stat st; io(fstat(fd,&st)==0,"stat recovery state"); require(st.st_size>=24 && uint64_t(st.st_size)<=limit+24,"invalid recovery size");
      std::string bytes(st.st_size,'\0'); size_t offset=0;
      while(offset<bytes.size()) { auto n=read(fd,&bytes[offset],bytes.size()-offset); if(n<0 && errno==EINTR) continue; io(n>0,"read recovery state"); offset+=n; }
      record_=decode(bytes); present_=true; close(fd);
    } catch(...) { close(fd); throw; }
  } catch(...) { if(lock_fd_>=0) close(lock_fd_); if(directory_fd_>=0) close(directory_fd_); throw; }
}
Store::~Store() { if(lock_fd_>=0) close(lock_fd_); if(directory_fd_>=0) close(directory_fd_); }
const Record & Store::record() const { require(!failed_,"recovery store failed"); require(present_,"missing recovery record"); return record_; }
void Store::save(Record next, const char * operation) {
  require(!failed_,"recovery store failed");
  next.generation=present_?record_.generation+1:1;
  auto bytes=encode(next); auto point=[&](const char * p){fault_point(std::string(operation)+"."+p);};
  int fd=-1;
  try {
    fd=openat(directory_fd_,"state.next",O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC,0600); io(fd>=0,"create recovery record");
    point("opened"); size_t half=bytes.size()/2;
    write_all(fd,bytes.data(),half); point("half_written");
    write_all(fd,bytes.data()+half,bytes.size()-half); point("written");
    io(fsync(fd)==0,"sync recovery record"); point("file_synced");
    io(close(fd)==0,"close recovery record"); fd=-1;
    io(renameat(directory_fd_,"state.next",directory_fd_,"state")==0,"replace recovery record"); point("renamed");
    io(fsync(directory_fd_)==0,"sync recovery directory"); point("directory_synced");
    record_=std::move(next); present_=true;
  } catch(...) { failed_=true; if(fd>=0) close(fd); throw; }
}
void Store::fence(const Identity & id, uint64_t sequence, uint64_t required,
                  uint64_t applied, const std::string & checkpoint, const std::vector<Image> & history) {
  require(!present_,"fence would overwrite existing attempt");
  require(sequence && applied>=required && !checkpoint.empty() && !history.empty(),"incomplete fenced context");
  require(id.source!=id.target && id.source_epoch<UINT64_MAX,"invalid execution epoch");
  Record r; r.id=id; r.owner_epoch=id.source_epoch; r.sequence=sequence; r.required_lsn=required;
  r.applied_lsn=applied; r.checkpoint=checkpoint; r.history=history; save(r,"fence");
}
bool Store::install(const Identity & id, uint64_t epoch) {
  require(!failed_,"recovery store failed");
  if(!present_ || !same(id,record_.id) || epoch!=id.source_epoch || record_.phase==Phase::Aborted) return false;
  if(record_.phase!=Phase::Fenced) return record_.owner_epoch==epoch+1;
  auto r=record_; r.phase=Phase::Installed; r.owner_epoch=epoch+1; save(r,"install"); return true;
}
bool Store::can_execute(uint64_t node, uint64_t epoch) const {
  return !failed_ && present_ && record_.phase==Phase::Installed && node==record_.id.target && epoch==record_.owner_epoch;
}
bool Store::prepare(const Identity & id, uint64_t epoch, uint64_t timestamp, const std::vector<Image> & writes) {
  require(!failed_,"recovery store failed");
  if(!present_ || !same(id,record_.id) || epoch!=record_.owner_epoch || timestamp<=id.attempt || writes.empty()) return false;
  if(record_.phase==Phase::Prepared || record_.phase==Phase::Committed) {
    Codec a,b; a.put_images(writes); b.put_images(record_.redo);
    return record_.commit_ts==timestamp && a.bytes==b.bytes;
  }
  if(record_.phase!=Phase::Installed) return false;
  for(const auto & i:writes) require(i.timestamp==timestamp && i.part==id.part,"invalid prepared redo");
  auto r=record_; r.phase=Phase::Prepared; r.commit_ts=timestamp; r.redo=writes; save(r,"prepare"); return true;
}
bool Store::commit(const Identity & id, uint64_t epoch, uint64_t timestamp, const std::vector<Image> & writes) {
  require(!failed_,"recovery store failed");
  if(!present_ || !same(id,record_.id) || epoch!=record_.owner_epoch || timestamp<=id.attempt) return false;
  if(record_.phase==Phase::Committed) {
    Codec a,b; a.put_images(writes); b.put_images(record_.redo);
    return record_.commit_ts==timestamp && a.bytes==b.bytes;
  }
  if(record_.phase!=Phase::Installed && record_.phase!=Phase::Prepared) return false;
  if(writes.empty()) return false;
  if(record_.phase==Phase::Prepared) {
    Codec a,b; a.put_images(writes); b.put_images(record_.redo);
    if(record_.commit_ts!=timestamp || a.bytes!=b.bytes) return false;
  }
  for(const auto & i:writes) require(i.timestamp==timestamp && i.part==id.part,"invalid commit redo");
  auto r=record_; r.phase=Phase::Committed; r.commit_ts=timestamp; r.redo=writes; save(r,"decision"); return true;
}
bool Store::abort(const Identity & id) {
  require(!failed_,"recovery store failed");
  if(!present_ || !same(id,record_.id) || record_.phase==Phase::Committed) return false;
  if(record_.phase==Phase::Aborted) return true;
  auto r=record_; r.phase=Phase::Aborted; save(r,"abort"); return true;
}
void Store::restore_data(TPCCWorkload & wl) const {
  for(const auto & i:record().history) apply(wl,i);
}
void Store::restore_continuation(TPCCTxnManager & txn, uint64_t epoch) const {
  require(can_execute(g_node_id,epoch),"continuation has no execution authority");
  require(txn.get_txn_id()==record_.id.txn,"wrong continuation transaction");
  require(txn.import_relay_checkpoint(record_.checkpoint,record_.id.source)==RCOK,"checkpoint restore failed");
  require(txn.get_timestamp()==record_.id.attempt,"checkpoint attempt mismatch");
  txn.relay_applied_sequence=record_.sequence;
}
void Store::replay_commit(TPCCWorkload & wl) const {
  require(record().phase==Phase::Committed,"no durable commit decision");
  unsigned index=0;
  for(const auto & i:record_.redo) { apply(wl,i); fault_point("redo."+std::to_string(++index)); }
}
std::vector<Image> capture_history(const std::vector<row_t *> & rows) {
  std::vector<Image> out;
  for(auto * row:rows) for(const auto & v:row->manager->export_history(UINT64_MAX))
    out.push_back({row->get_table_name(),row->get_primary_key(),row->get_part_id(),v.timestamp,v.bytes});
  return out;
}
std::vector<Image> capture_writes(TPCCTxnManager & txn, uint64_t timestamp) {
  require(txn.txn->insert_rows.size()==0,"insert redo is not supported by this adapter");
  std::vector<Image> out;
  for(uint64_t i=0;i<txn.txn->accesses.size();++i) {
    auto * a=txn.txn->accesses[i]; if(a->type!=WR) continue;
    out.push_back({a->orig_row->get_table_name(),a->orig_row->get_primary_key(),a->orig_row->get_part_id(),timestamp,
                   std::string(a->data->get_data(),a->data->get_tuple_size())});
  }
  return out;
}
}
