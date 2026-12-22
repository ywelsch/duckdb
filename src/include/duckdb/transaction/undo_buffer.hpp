//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/undo_buffer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/enums/undo_flags.hpp"
#include "duckdb/transaction/undo_buffer_allocator.hpp"
#include "duckdb/common/enums/active_transaction_state.hpp"
#include "duckdb/common/enums/index_removal_type.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/reference_map.hpp"

namespace duckdb {
class BufferManager;
class ClientContext;
class CommitDropState;
class DataTable;
class DuckTransaction;
class StorageCommitState;
class WriteAheadLog;
struct UndoBufferPointer;
struct CommitInfo;

struct UndoBufferProperties {
	idx_t estimated_size = 0;
	bool has_updates = false;
	bool has_deletes = false;
	bool has_index_deletes = false;
	bool has_catalog_changes = false;
	bool has_dropped_entries = false;
};

//! The undo buffer of a transaction is used to hold previous versions of tuples
//! that might be required in the future (because of rollbacks or previous
//! transactions accessing them)
class UndoBuffer {
public:
	struct IteratorState {
		BufferHandle handle;
		optional_ptr<UndoBufferEntry> current;
		data_ptr_t start;
		data_ptr_t end;
		bool started = false;
	};

public:
	explicit UndoBuffer(DuckTransaction &transaction, ClientContext &context);

	//! Write a specified entry to the undo buffer
	UndoBufferReference CreateEntry(UndoFlags type, idx_t len);

	bool ChangesMade();
	UndoBufferProperties GetProperties();
	//! Returns the indexed tables whose committed rows this transaction all deletes, so that its commit can clear
	//! their indexes at once.
	vector<reference<DataTable>> GetTablesWithAllRowsDeleted();

	//! Cleanup the undo buffer
	void Cleanup(VisibilityBound lowest_visibility_bound);
	//! Commit the changes made in the UndoBuffer: should be called on commit
	void WriteToWAL(WriteAheadLog &wal, optional_ptr<StorageCommitState> commit_state);
	//! Iterate the undo buffer and commit each entry. Deferred drop side effects accumulate in
	//! info.drop_state so they can be applied after the commit chain succeeds.
	void Commit(UndoBuffer::IteratorState &iterator_state, CommitInfo &info);
	//! Revert committed changes made in the UndoBuffer up until the currently committed state
	void RevertCommit(UndoBuffer::IteratorState &iterator_state, transaction_t transaction_id);
	//! Rollback the changes made in this UndoBuffer: should be called on
	//! rollback
	void Rollback();

private:
	DuckTransaction &transaction;
	UndoBufferAllocator allocator;
	ActiveTransactionState active_transaction_state = ActiveTransactionState::UNSET;
	//! Number of entries already cleaned up, so that a cleanup that threw part-way can be resumed
	idx_t cleaned_up_entries = 0;
	//! Tables whose indexes the commit clears at once after committing every entry. Until then their indexes are
	//! untouched, so a commit that fails before has nothing to revert in them.
	reference_set_t<DataTable> pending_index_clears;
	//! Tables whose deleted_rows_in_use the cleanup cleared at once, so that a resumed cleanup skips their rows.
	reference_set_t<DataTable> cleared_deleted_rows;

private:
	//! Returns the number of rows this transaction deletes from each indexed table, in the order of the first delete.
	vector<pair<reference<DataTable>, idx_t>> GetIndexedDeleteCounts();
	//! Clears the indexes of the pending tables at once, or row by row if that is no longer possible.
	void ClearPendingIndexes(IndexRemovalType removal_type, optional_idx active_checkpoint);
	template <class T>
	void IterateEntries(UndoBuffer::IteratorState &state, T &&callback);
	template <class T>
	void ReverseIterateEntries(UndoBuffer::IteratorState &end_state, T &&callback);
	template <class T>
	void ReverseIterateEntries(T &&callback);
};

} // namespace duckdb
