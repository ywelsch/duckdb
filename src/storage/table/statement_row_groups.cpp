#include "duckdb/storage/table/statement_row_groups.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

static constexpr const char *STATEMENT_ROW_GROUPS_KEY = "statement_row_groups";

//! Sets how to translate between the row ids of the row groups and those the transaction has seen of the table
static void SetRowIdTranslation(DuckTransaction &transaction, RowGroupCollection &collection,
                                ReaderRowGroups &row_groups) {
	auto pinned_version = transaction.GetRowIdPin(collection);
	if (pinned_version.IsValid()) {
		row_groups.row_id_translation =
		    collection.GetRowIdTranslation(pinned_version.GetIndex(), row_groups.row_id_version);
	}
}

ReaderRowGroups StatementRowGroups::Read(ClientContext &context, DuckTransaction &transaction,
                                         const shared_ptr<RowGroupCollection> &collection) {
	if (!context.transaction.HasActiveTransaction() || context.transaction.GetActiveQuery() == MAXIMUM_QUERY_ID) {
		// no statement is running: nothing would let go of the row groups
		auto result = collection->GetLiveRowGroups();
		SetRowIdTranslation(transaction, *collection, result);
		return result;
	}
	auto state = context.GetContext().GetRegisteredState().GetOrCreate<StatementRowGroups>(STATEMENT_ROW_GROUPS_KEY);
	return state->ReadInternal(transaction, collection, true);
}

ReaderRowGroups StatementRowGroups::Peek(ClientContext &context, const shared_ptr<RowGroupCollection> &collection) {
	auto state = context.GetContext().GetRegisteredState().Get<StatementRowGroups>(STATEMENT_ROW_GROUPS_KEY);
	if (!state) {
		return collection->GetLiveRowGroups();
	}
	return state->ReadInternal(nullptr, collection, false);
}

void StatementRowGroups::NamesRowIds(ClientContext &context) {
	auto state = context.GetContext().GetRegisteredState().GetOrCreate<StatementRowGroups>(STATEMENT_ROW_GROUPS_KEY);
	lock_guard<mutex> guard(state->lock);
	// before its first read, so that every table is pinned together with reading it
	D_ASSERT(state->read_tables.empty());
	state->names_row_ids = true;
}

ReaderRowGroups StatementRowGroups::ReadInternal(optional_ptr<DuckTransaction> transaction,
                                                 const shared_ptr<RowGroupCollection> &collection, bool keep) {
	lock_guard<mutex> guard(lock);
	auto entry = read_tables.find(*collection);
	if (entry == read_tables.end()) {
		const bool pin = keep && names_row_ids && transaction;
		// the pin is taken together with the first read, so that it is for the row ids the statement sees
		auto result = pin ? transaction->PinRowIds(collection) : collection->GetLiveRowGroups();
		if (transaction) {
			SetRowIdTranslation(*transaction, *collection, result);
		}
		if (keep) {
			read_tables.emplace(*collection, ReadTable {collection, result});
		}
		return result;
	}
	auto &first_read = entry->second.first_read;
	auto result = collection->GetLiveRowGroups();
	if (first_read.row_id_version != result.row_id_version) {
		// a checkpoint gave the rows new row ids since: the statement keeps reading them where they were
		result = first_read;
		result.stale = true;
	}
	// a pin taken since the first read is for these row ids or later ones: the translation is that of the first read
	result.row_id_translation = first_read.row_id_translation;
	return result;
}

void StatementRowGroups::StatementEnd(ClientContext &context) {
	Release();
}

void StatementRowGroups::QueryEnd() {
	Release();
}

void StatementRowGroups::Release() {
	lock_guard<mutex> guard(lock);
	read_tables.clear();
	names_row_ids = false;
}

} // namespace duckdb
