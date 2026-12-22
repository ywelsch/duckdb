#include "duckdb/transaction/undo_buffer.hpp"

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_index_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/list.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/execution/index/bound_index.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/write_ahead_log.hpp"
#include "duckdb/transaction/cleanup_state.hpp"
#include "duckdb/transaction/commit_state.hpp"
#include "duckdb/transaction/delete_info.hpp"
#include "duckdb/transaction/rollback_state.hpp"
#include "duckdb/transaction/wal_write_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

namespace duckdb {
constexpr uint32_t UNDO_ENTRY_HEADER_SIZE = sizeof(UndoFlags) + sizeof(uint32_t);

UndoBuffer::UndoBuffer(DuckTransaction &transaction_p, ClientContext &context_p)
    : transaction(transaction_p), allocator(DatabaseInstance::GetDatabase(context_p).GetBufferManager()) {
}

UndoBufferReference UndoBuffer::CreateEntry(UndoFlags type, idx_t len) {
	idx_t alloc_len = AlignValue<idx_t>(len + UNDO_ENTRY_HEADER_SIZE);
	auto handle = allocator.Allocate(alloc_len);
	auto data = handle.GetDataMutable();
	// write the undo entry metadata
	Store<UndoFlags>(type, data);
	data += sizeof(UndoFlags);
	Store<uint32_t>(UnsafeNumericCast<uint32_t>(alloc_len - UNDO_ENTRY_HEADER_SIZE), data);
	// increment the position of the header past the undo entry metadata
	handle.position += UNDO_ENTRY_HEADER_SIZE;
	return handle;
}

template <class T>
void UndoBuffer::IterateEntries(UndoBuffer::IteratorState &state, T &&callback) {
	// iterate in insertion order: start with the tail
	state.current = allocator.tail.get();
	state.started = true;
	while (state.current) {
		state.handle = allocator.buffer_manager.Pin(state.current->block);
		state.start = state.handle.GetDataMutable();
		state.end = state.start + state.current->position;
		while (state.start < state.end) {
			auto len_position = state.start + sizeof(UndoFlags);
			auto payload_position = len_position + sizeof(uint32_t);
			auto type = Load<UndoFlags>(state.start);
			auto len = Load<uint32_t>(len_position);

			callback(type, payload_position);
			state.start = payload_position + len;
		}
		state.current = state.current->prev;
	}
}

template <class T>
void UndoBuffer::ReverseIterateEntries(UndoBuffer::IteratorState &end_state, T &&callback) {
	if (!end_state.started) {
		return;
	}

	idx_t end_position = 0;
	if (end_state.current) {
		auto block_start = end_state.handle.GetDataMutable();
		D_ASSERT(end_state.start >= block_start);
		end_position = NumericCast<idx_t>(end_state.start - block_start);
		D_ASSERT(end_position <= end_state.current->position);
	}

	// Start at the newest committed entry and iterate back to the oldest one.
	auto current = end_state.current ? end_state.current : allocator.head.get();
	while (current) {
		auto handle = allocator.buffer_manager.Pin(current->block);
		data_ptr_t start = handle.GetDataMutable();
		data_ptr_t end = start + (current == end_state.current ? end_position : current->position);
		vector<pair<UndoFlags, data_ptr_t>> nodes;
		while (start < end) {
			auto type = Load<UndoFlags>(start);
			start += sizeof(UndoFlags);
			auto len = Load<uint32_t>(start);
			start += sizeof(uint32_t);
			nodes.emplace_back(type, start);
			start += len;
		}
		for (idx_t i = nodes.size(); i > 0; i--) {
			callback(nodes[i - 1].first, nodes[i - 1].second);
		}
		current = current->next.get();
	}
}

template <class T>
void UndoBuffer::ReverseIterateEntries(T &&callback) {
	UndoBuffer::IteratorState state;
	state.started = true;
	ReverseIterateEntries(state, std::forward<T>(callback));
}

bool UndoBuffer::ChangesMade() {
	// we need to search for any index creation entries
	return allocator.head.get();
}

UndoBufferProperties UndoBuffer::GetProperties() {
	UndoBufferProperties properties;
	if (!ChangesMade()) {
		return properties;
	}
	auto node = allocator.head.get();
	while (node) {
		properties.estimated_size += node->position;
		node = node->next.get();
	}

	// we need to search for any index creation entries
	IteratorState iterator_state;
	IterateEntries(iterator_state, [&](UndoFlags entry_type, data_ptr_t data) {
		switch (entry_type) {
		case UndoFlags::UPDATE_TUPLE:
			properties.has_updates = true;
			break;
		case UndoFlags::DELETE_TUPLE: {
			auto info = reinterpret_cast<DeleteInfo *>(data);
			if (info->is_consecutive) {
				properties.estimated_size += sizeof(row_t) * info->count;
			}
			if (info->table->GetStorage().HasIndexes()) {
				properties.has_index_deletes = true;
			}
			properties.has_deletes = true;
			break;
		}
		case UndoFlags::CATALOG_ENTRY: {
			properties.has_catalog_changes = true;

			auto catalog_entry = Load<CatalogEntry *>(data);
			auto &parent = catalog_entry->Parent();
			switch (parent.type) {
			case CatalogType::DELETED_ENTRY:
				properties.has_dropped_entries = true;
				break;
			case CatalogType::INDEX_ENTRY: {
				auto &index = parent.Cast<DuckIndexEntry>();
				properties.estimated_size += index.initial_index_size;
				break;
			}
			default:
				break;
			}
			break;
		}
		default:
			break;
		}
	});
	return properties;
}

vector<pair<reference<DataTable>, idx_t>> UndoBuffer::GetIndexedDeleteCounts() {
	vector<pair<reference<DataTable>, idx_t>> result;
	reference_map_t<DataTable, idx_t> table_offsets;
	IteratorState iterator_state;
	IterateEntries(iterator_state, [&](UndoFlags type, data_ptr_t data) {
		if (type != UndoFlags::DELETE_TUPLE) {
			return;
		}
		auto info = reinterpret_cast<DeleteInfo *>(data);
		auto &table = info->table->GetStorage();
		if (!table.HasIndexes()) {
			return;
		}
		auto entry = table_offsets.find(table);
		if (entry == table_offsets.end()) {
			table_offsets.insert(make_pair(reference<DataTable>(table), result.size()));
			result.emplace_back(table, info->count);
		} else {
			result[entry->second].second += info->count;
		}
	});
	return result;
}

vector<reference<DataTable>> UndoBuffer::GetTablesWithAllRowsDeleted() {
	vector<reference<DataTable>> result;
	if (!ChangesMade()) {
		return result;
	}
	for (auto &entry : GetIndexedDeleteCounts()) {
		// Delete infos only hold the rows this transaction deleted, each once: a matching count covers every row.
		if (entry.first.get().GetCommittedRowCount() == entry.second) {
			result.push_back(entry.first);
		}
	}
	return result;
}

void UndoBuffer::Cleanup(VisibilityBound lowest_visibility_bound) {
	// garbage collect everything in the Undo Chunk
	// this should only happen if
	//  (1) the transaction this UndoBuffer belongs to has successfully
	//  committed
	//      (on Rollback the Rollback() function should be called, that clears
	//      the chunks)
	//  (2) there is no active transaction with start_id < commit_id of this
	//  transaction
	CleanupState state(transaction, lowest_visibility_bound, active_transaction_state);
	if (active_transaction_state != ActiveTransactionState::NO_OTHER_TRANSACTIONS) {
		// A commit that moved every removed row of an index into deleted_rows_in_use at once is cleaned up at once.
		for (auto &entry : GetIndexedDeleteCounts()) {
			auto &table = entry.first.get();
			if (cleared_deleted_rows.find(table) != cleared_deleted_rows.end() ||
			    table.TryRemoveAllFromIndexes(IndexRemovalType::DELETED_ROWS_IN_USE, optional_idx(),
			                                  transaction.GetTransactionId())) {
				cleared_deleted_rows.insert(table);
				state.SkipIndexRemoval(table);
			}
		}
	}
	UndoBuffer::IteratorState iterator_state;
	idx_t entry_idx = 0;
	IterateEntries(iterator_state, [&](UndoFlags type, data_ptr_t data) {
		if (entry_idx++ < cleaned_up_entries) {
			return;
		}
		state.CleanupEntry(type, data);
		cleaned_up_entries++;
	});
}

void UndoBuffer::WriteToWAL(WriteAheadLog &wal, optional_ptr<StorageCommitState> commit_state) {
	WALWriteState state(transaction, wal, commit_state);
	UndoBuffer::IteratorState iterator_state;
	IterateEntries(iterator_state, [&](UndoFlags type, data_ptr_t data) { state.CommitEntry(type, data); });
}

void UndoBuffer::Commit(UndoBuffer::IteratorState &iterator_state, CommitInfo &info) {
	active_transaction_state = info.active_transactions;

	CommitState state(transaction, info.commit_id, active_transaction_state, CommitMode::COMMIT);
	// A table whose committed rows this transaction all deletes ends up with empty indexes. Clear them at once after
	// every entry is committed instead of removing the rows one by one.
	pending_index_clears.clear();
	const auto removal_type = CommitState::GetIndexRemovalType(active_transaction_state, CommitMode::COMMIT);
	const auto active_checkpoint =
	    transaction.GetTransactionManager().Cast<DuckTransactionManager>().GetActiveCheckpoint();
	for (auto &table : GetTablesWithAllRowsDeleted()) {
		if (table.get().CanRemoveAllFromIndexes(removal_type, active_checkpoint, transaction.GetTransactionId())) {
			pending_index_clears.insert(table);
			state.SkipIndexRemoval(table);
		}
	}
	// EXPERIMENT: DUCKDB_EXP_INDEX_LOAD_THREADS=N loads the indexes of a table in parallel before removing many rows.
	static const idx_t load_threads = [] {
		auto value = getenv("DUCKDB_EXP_INDEX_LOAD_THREADS");
		return value ? idx_t(std::stoull(value)) : idx_t(0);
	}();
	if (load_threads > 0) {
		for (auto &entry : GetIndexedDeleteCounts()) {
			auto &table = entry.first.get();
			if (entry.second >= 8192 && pending_index_clears.find(table) == pending_index_clears.end()) {
				table.LoadIndexesForBulkRemoval(load_threads);
			}
		}
	}
	IterateEntries(iterator_state, [&](UndoFlags type, data_ptr_t data) { state.CommitEntry(type, data, info); });
	state.FinishIndexRemoval();
	ClearPendingIndexes(removal_type, active_checkpoint);
	state.Verify();
}

void UndoBuffer::ClearPendingIndexes(IndexRemovalType removal_type, optional_idx active_checkpoint) {
	reference_set_t<DataTable> row_by_row_tables;
	// A failure here can leave the indexes of a table partly cleared: like a failed row by row removal, it is fatal.
	try {
		while (!pending_index_clears.empty()) {
			auto &table = pending_index_clears.begin()->get();
			if (!table.TryRemoveAllFromIndexes(removal_type, active_checkpoint, transaction.GetTransactionId())) {
				row_by_row_tables.insert(table);
			}
			// From here on a reverted commit re-adds the removed rows of the table, like after a row by row removal.
			pending_index_clears.erase(table);
		}
	} catch (std::exception &ex) {
		throw FatalException(ErrorData(ex).Message());
	}
	if (row_by_row_tables.empty()) {
		return;
	}
	// Something changed since the commit started, e.g., an index was added: remove the rows one by one after all.
	IndexDataRemover index_data_remover(transaction, *transaction.context.lock(), removal_type);
	IteratorState iterator_state;
	IterateEntries(iterator_state, [&](UndoFlags type, data_ptr_t data) {
		if (type != UndoFlags::DELETE_TUPLE) {
			return;
		}
		auto info = reinterpret_cast<DeleteInfo *>(data);
		if (row_by_row_tables.find(info->table->GetStorage()) != row_by_row_tables.end()) {
			index_data_remover.PushDelete(*info);
		}
	});
	index_data_remover.Verify();
}

void UndoBuffer::RevertCommit(UndoBuffer::IteratorState &end_state, transaction_t transaction_id) {
	CommitState state(transaction, transaction_id, active_transaction_state, CommitMode::REVERT_COMMIT);
	// The indexes of tables that were still waiting to be cleared are unchanged: there is nothing to revert in them.
	for (auto &table : pending_index_clears) {
		state.SkipIndexRemoval(table);
	}
	pending_index_clears.clear();
	ReverseIterateEntries(end_state, [&](UndoFlags type, data_ptr_t data) { state.RevertCommit(type, data); });

	state.Verify();
}

void UndoBuffer::Rollback() {
	// rollback needs to be performed in reverse
	RollbackState state(transaction);
	ReverseIterateEntries([&](UndoFlags type, data_ptr_t data) { state.RollbackEntry(type, data); });
}
} // namespace duckdb
