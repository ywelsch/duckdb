#include "duckdb/storage/table/statement_row_groups.hpp"

#include "duckdb/main/client_context.hpp"

namespace duckdb {

static constexpr const char *STATEMENT_ROW_GROUPS_KEY = "statement_row_groups";

ReaderRowGroups StatementRowGroups::Read(ClientContext &context, const shared_ptr<RowGroupCollection> &collection) {
	if (!context.transaction.HasActiveTransaction() || context.transaction.GetActiveQuery() == MAXIMUM_QUERY_ID) {
		// no statement is running: nothing would let go of the row groups
		return collection->GetLiveRowGroups();
	}
	auto state = context.GetContext().GetRegisteredState().GetOrCreate<StatementRowGroups>(STATEMENT_ROW_GROUPS_KEY);
	return state->ReadInternal(collection, true);
}

ReaderRowGroups StatementRowGroups::Peek(ClientContext &context, const shared_ptr<RowGroupCollection> &collection) {
	auto state = context.GetContext().GetRegisteredState().Get<StatementRowGroups>(STATEMENT_ROW_GROUPS_KEY);
	if (!state) {
		return collection->GetLiveRowGroups();
	}
	return state->ReadInternal(collection, false);
}

ReaderRowGroups StatementRowGroups::ReadInternal(const shared_ptr<RowGroupCollection> &collection, bool keep) {
	auto live = collection->GetLiveRowGroups();
	lock_guard<mutex> guard(lock);
	auto entry = read_tables.find(*collection);
	if (entry == read_tables.end()) {
		if (keep) {
			read_tables.emplace(*collection, ReadTable {collection, live});
		}
		return live;
	}
	auto &first_read = entry->second.first_read;
	if (first_read.row_id_version == live.row_id_version) {
		return live;
	}
	// a checkpoint gave the rows new row ids since the first read: the statement keeps reading them where they were
	auto result = first_read;
	result.stale = true;
	return result;
}

void StatementRowGroups::StatementEnd(ClientContext &context) {
	lock_guard<mutex> guard(lock);
	read_tables.clear();
}

void StatementRowGroups::QueryEnd() {
	lock_guard<mutex> guard(lock);
	read_tables.clear();
}

} // namespace duckdb
