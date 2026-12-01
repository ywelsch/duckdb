//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/statement_row_groups.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"

namespace duckdb {
class DuckTransaction;

//! The row groups the running statement reads each table from: its scans of a table all see the same row ids
class StatementRowGroups : public ClientContextState {
public:
	//! The row groups the running statement reads the table from - its first read of the table keeps them
	static ReaderRowGroups Read(ClientContext &context, DuckTransaction &transaction,
	                            const shared_ptr<RowGroupCollection> &collection);
	//! The same without keeping them, for use before the statement runs
	static ReaderRowGroups Peek(ClientContext &context, const shared_ptr<RowGroupCollection> &collection);
	//! The running statement names rowid: its transaction keeps seeing the row ids of the tables the statement reads
	static void NamesRowIds(ClientContext &context);

	void StatementEnd(ClientContext &context) override;
	void QueryEnd() override;

private:
	struct ReadTable {
		shared_ptr<RowGroupCollection> collection;
		//! The row groups of the statement's first read of the table
		ReaderRowGroups first_read;
	};

	ReaderRowGroups ReadInternal(optional_ptr<DuckTransaction> transaction,
	                             const shared_ptr<RowGroupCollection> &collection, bool keep);
	void Release();

private:
	mutex lock;
	//! The tables the running statement has read
	reference_map_t<RowGroupCollection, ReadTable> read_tables;
	bool names_row_ids = false;
};

} // namespace duckdb
