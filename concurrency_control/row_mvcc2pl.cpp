#include "row_mvcc2pl.h"

class table_t;

namespace {

void lock_version_list(bool & latch) {
    while (!ATOM_CAS(latch, false, true)) {
    }
}

void unlock_version_list(bool & latch) {
    bool ok = ATOM_CAS(latch, true, false);
    assert(ok);
}

void free_version_node(MVCCTransNode * node) {
    if (!node) {
        return;
    }
    if (node->row) {
        node->row->free_row();
        mem_allocator.free(node->row, sizeof(row_t));
    }
    mem_allocator.free(node, sizeof(MVCCTransNode));
}

}  // namespace

void MVCCRow::init(row_t * row) {
    origin_row_ = row;
    list_head_ = NULL;
    list_length_ = 0;
    latch_ = false;
}

RC MVCCRow::writeVersion(TxnManager * txn_man) {
    MVCCTransNode * new_node =
        (MVCCTransNode *)mem_allocator.alloc(sizeof(MVCCTransNode));
    row_t * new_row = (row_t *)mem_allocator.alloc(sizeof(row_t));

    table_t * table = origin_row_->get_table();
    new_row->init(table, origin_row_->get_part_id(), origin_row_->get_row_id());
    // readVersion supplies an owned copy, protected from concurrent GC.
    row_t * source_copy = txn_man->cur_row;
    new_row->copy(source_copy);
    source_copy->free_row();
    mem_allocator.free(source_copy, sizeof(row_t));

    new_node->next = NULL;
    new_node->row = new_row;
    new_node->flag_ = EXEC;
    new_node->txn_id = txn_man->get_txn_id();
    new_node->ts = txn_man->get_timestamp();
    new_node->lsn = 0;

    lock_version_list(latch_);
    new_node->next = list_head_;
    list_head_ = new_node;
    ++list_length_;
    unlock_version_list(latch_);

    txn_man->cur_row = new_row;
    INC_STATS(txn_man->get_thd_id(), mvcc2pl_write_version_cnt, 1);
    if (list_length_ >= HIS_RECYCLE_LEN) {
        gabbageCollection(txn_man);
    }
    return RCOK;
}

void MVCCRow::dump() {
    lock_version_list(latch_);
    MVCCTransNode * cur_node = list_head_;
    while (cur_node) {
        cur_node = cur_node->next;
    }
    unlock_version_list(latch_);
    glob_manager.lock_manager.lockRequestDump(origin_row_->get_primary_key(),
                                              origin_row_->get_table_name());
}

RC MVCCRow::touchWriteVersion(TxnManager * txn_man) {
    lock_version_list(latch_);
    MVCCTransNode * cur_node = list_head_;
    while (cur_node) {
        if (cur_node->txn_id == txn_man->get_txn_id()) {
            assert(txn_man->get_commit_timestamp() > txn_man->get_timestamp());
            cur_node->ts = txn_man->get_commit_timestamp();
            cur_node->flag_ = FIN;
        }
        cur_node = cur_node->next;
    }
    unlock_version_list(latch_);
    if (list_length_ > 1) {
        gabbageCollection(txn_man);
    }
    return RCOK;
}

RC MVCCRow::readVersion(TxnManager * txn_man, bool snapshot_read) {
    MVCCTransNode * visible_node = NULL;
    bool saw_other_uncommitted = false;

    lock_version_list(latch_);
    MVCCTransNode * cur_node = list_head_;
    while (cur_node) {
        if (cur_node->flag_ == FIN &&
            (!snapshot_read || cur_node->ts <= txn_man->get_snapshot_timestamp()) &&
            (!visible_node || cur_node->ts > visible_node->ts)) {
            visible_node = cur_node;
            INC_STATS(txn_man->get_thd_id(), mvcc2pl_read_history_version_cnt, 1);
        }
        if (cur_node->flag_ == EXEC && cur_node->txn_id == txn_man->get_txn_id()) {
            visible_node = cur_node;
            INC_STATS(txn_man->get_thd_id(), mvcc2pl_read_own_version_cnt, 1);
            break;
        }
        if (cur_node->flag_ == EXEC) {
            saw_other_uncommitted = true;
        }
        cur_node = cur_node->next;
    }
    row_t * visible_row = visible_node ? visible_node->row : origin_row_;
    // GC takes this same latch. Complete the copy before releasing it.
    row_t * visible_copy = (row_t *)mem_allocator.alloc(sizeof(row_t));
    visible_copy->init(visible_row->get_table(), visible_row->get_part_id(),
                       visible_row->get_row_id());
    visible_copy->copy(visible_row);
    unlock_version_list(latch_);
    txn_man->cur_row = visible_copy;

    if (!visible_node) {
        INC_STATS(txn_man->get_thd_id(), mvcc2pl_read_origin_version_cnt, 1);
    }
    if (saw_other_uncommitted) {
        INC_STATS(txn_man->get_thd_id(), mvcc2pl_read_uncommitted_bypass_cnt, 1);
    }
    return RCOK;
}

RC MVCCRow::access(access_t type, TxnManager * txn_man, row_t *& row) {
    RC rc = RCOK;
    const bool write_access = (type == WR);
    if (type == WR && !txn_man->relay_destination) {
        string table_name = origin_row_->get_table_name();
        rc = glob_manager.lock_manager.lockRow(txn_man, LOCK_EX,
                                               origin_row_->get_primary_key(),
                                               table_name);
    }
    if (rc != RCOK) {
        if (txn_man->relay_target)
            fprintf(stderr, "RELAY_INSTALL_CONFLICT txn=%lu snapshot=%lu table=%s key=%lu rc=%u\n",
                    txn_man->get_txn_id(), txn_man->get_timestamp(), origin_row_->get_table_name(),
                    origin_row_->get_primary_key(), (unsigned)rc);
        return rc;
    }
    if (write_access && !txn_man->relay_destination) {
        bool newer_commit = false;
        lock_version_list(latch_);
        for (MVCCTransNode * n = list_head_; n; n = n->next) {
            if (n->flag_ == FIN && n->ts > txn_man->get_snapshot_timestamp()) {
                if (txn_man->relay_target || getenv("RELAY_OPERATION_TRACE"))
                    fprintf(stdout, "RELAY_INSTALL_NEWER_COMMIT txn=%lu snapshot=%lu table=%s key=%lu version_ts=%lu read_snapshot=%lu\n",
                            txn_man->get_txn_id(), txn_man->get_timestamp(), origin_row_->get_table_name(),
                            origin_row_->get_primary_key(), n->ts,txn_man->get_snapshot_timestamp());
                newer_commit = true;
                break;
            }
        }
        unlock_version_list(latch_);
        if (newer_commit) {
            // This access is not in txn->accesses yet; release its lock here.
            glob_manager.lock_manager.unlockRow(txn_man, origin_row_->get_primary_key(),
                                                 origin_row_->get_table_name());
            return Abort;
        }
    }
    readVersion(txn_man);
    if (write_access) {
        writeVersion(txn_man);
    }
    row = txn_man->cur_row;
    return rc;
}

RC MVCCRow::rollbackVersion(TxnManager * txn_man) {
    lock_version_list(latch_);
    MVCCTransNode * cur_node = list_head_;
    MVCCTransNode * pre_node = NULL;
    while (cur_node) {
        if (cur_node->txn_id == txn_man->get_txn_id()) {
            MVCCTransNode * next_node = cur_node->next;
            if (pre_node) {
                pre_node->next = next_node;
            } else {
                list_head_ = next_node;
            }
            free_version_node(cur_node);
            cur_node = next_node;
            --list_length_;
            continue;
        }
        pre_node = cur_node;
        cur_node = cur_node->next;
    }
    unlock_version_list(latch_);
    return RCOK;
}

void MVCCRow::gabbageCollection(TxnManager * txn_man) {
    (void)txn_man;
    // Correctness-first bounded experiments retain committed history. The old
    // latest-only GC invalidated active snapshots. Reclamation requires a global
    // low watermark that also covers participants and snapshots being migrated.
}

void MVCCRow::copy_committed(char * buffer, ts_t snapshot) {
    lock_version_list(latch_);
    MVCCTransNode * visible = nullptr;
    for (MVCCTransNode * n = list_head_; n; n = n->next) {
        if (n->flag_ == FIN && n->ts <= snapshot && (!visible || n->ts > visible->ts)) {
            visible = n;
        }
    }
    row_t * row = visible ? visible->row : origin_row_;
    memcpy(buffer, row->get_data(), row->get_tuple_size());
    unlock_version_list(latch_);
}

std::vector<MVCCRow::CommittedImage> MVCCRow::export_history(ts_t snapshot) {
    std::vector<CommittedImage> images;
    lock_version_list(latch_);
    images.push_back({0, std::string(origin_row_->get_data(), origin_row_->get_tuple_size())});
    for (MVCCTransNode * n = list_head_; n; n = n->next)
        if (n->flag_ == FIN && n->ts <= snapshot)
            images.push_back({n->ts, std::string(n->row->get_data(), n->row->get_tuple_size())});
    unlock_version_list(latch_);
    return images;
}

void MVCCRow::install_committed(ts_t timestamp, const char * bytes, size_t size) {
    assert(size == origin_row_->get_tuple_size());
    lock_version_list(latch_);
    if (timestamp == 0) {
        origin_row_->set_data(const_cast<char *>(bytes));
        unlock_version_list(latch_);
        return;
    }
    for (MVCCTransNode * n = list_head_; n; n = n->next) {
        if (n->flag_ == FIN && n->ts == timestamp) {
            assert(memcmp(n->row->get_data(), bytes, size) == 0);
            unlock_version_list(latch_);
            return;
        }
    }
    auto * n = (MVCCTransNode *)mem_allocator.alloc(sizeof(MVCCTransNode));
    n->row = (row_t *)mem_allocator.alloc(sizeof(row_t));
    n->row->init(origin_row_->get_table(), origin_row_->get_part_id(), origin_row_->get_row_id());
    n->row->set_data(const_cast<char *>(bytes));
    n->flag_ = FIN; n->txn_id = UINT64_MAX; n->ts = timestamp; n->lsn = 0;
    n->next = list_head_; list_head_ = n; ++list_length_;
    unlock_version_list(latch_);
}

bool MVCCRow::validate_write_snapshot(ts_t snapshot) {
    bool valid = true; lock_version_list(latch_);
    for (auto * n = list_head_; n; n = n->next)
        if (n->flag_ == FIN && n->ts > snapshot) { valid = false; break; }
    unlock_version_list(latch_); return valid;
}
