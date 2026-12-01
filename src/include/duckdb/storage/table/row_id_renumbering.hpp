//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/row_id_renumbering.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {
class Vector;

//! Where a checkpoint that merged row groups moved their rows. The row ids of all other rows stay as they are.
struct RowIdRenumbering {
	//! The rows of one merge: they got the row ids new_start, new_start + 1, ... in the order of their old row ids
	struct Run {
		idx_t new_start = 0;
		//! The row ids the merged row groups covered before, including those of the rows the merge left out
		idx_t old_begin = 0;
		idx_t old_end = 0;
		//! The old row id of each row that was kept
		vector<row_t> old_ids;
	};
	//! Sorted by new_start, which is also the order of the old row ids
	vector<Run> runs;

	//! The row id a row had before the checkpoint
	row_t ToOld(row_t new_id) const;
	//! The row id a row has after the checkpoint - false if the checkpoint left the row out
	bool TryToNew(row_t old_id, row_t &new_id) const;
};

//! Translates between the row ids a transaction has seen of a table and the row ids of the row groups it reads now
class RowIdTranslation {
public:
	//! The checkpoints between the two, oldest first. The translated row ids of a scan increase if the table never
	//! hands out a row id twice.
	RowIdTranslation(vector<shared_ptr<const RowIdRenumbering>> steps, bool increasing);

	//! From the row groups that are read to the row ids the transaction has seen
	row_t ToPinned(row_t row_id) const;
	//! Translates the first count row ids of a flat vector in place
	void ToPinned(Vector &row_ids, idx_t count) const;
	//! Throws if the translated row ids of consecutive rows of a scan are not increasing although they have to be
	void VerifyIncreasing(Vector &row_ids, idx_t count) const;
	//! From the row ids the transaction has seen to those of the row groups that are read
	row_t FromPinned(row_t row_id) const;
	//! The range [first, end) of the row ids the transaction has seen of the rows from first_row_id to last_row_id -
	//! false if that is not known to be one range
	bool TryGetPinnedRange(idx_t first_row_id, idx_t last_row_id, idx_t &first, idx_t &end) const;

private:
	vector<shared_ptr<const RowIdRenumbering>> steps;
	bool increasing;
};

} // namespace duckdb
