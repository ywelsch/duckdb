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

//! Where a checkpoint put the rows it wrote
struct RowIdRenumbering {
	//! The rows that a merge kept of one row group
	struct Source {
		Source(idx_t old_start, idx_t count);

		//! The row id of the first row of the row group before the merge, and the number of rows it had
		idx_t old_start;
		idx_t count;
		//! The number of rows the merge kept of the row groups before this one, and of this one
		idx_t kept_before = 0;
		idx_t kept = 0;
		//! One bit per row of the row group: set if the merge kept the row
		vector<uint64_t> kept_mask;
		//! Per 64 rows: the number of kept rows before them
		vector<uint32_t> kept_until;

		void SetKept(idx_t offset) {
			kept_mask[offset / 64] |= uint64_t(1) << (offset % 64);
		}
		//! Counts the kept rows, once all of them are set
		void Finalize(idx_t kept_before);
		//! The position of a row among the kept rows - false if the merge left it out
		bool TryGetRank(idx_t offset, idx_t &rank) const;
		//! The row that is at the position among the kept rows
		idx_t Select(idx_t rank) const;
	};
	//! Consecutive rows the checkpoint wrote: row groups it kept as they are, or the rows of one merge
	struct Range {
		idx_t new_start = 0;
		idx_t count = 0;
		//! The rows had row ids in [old_start, old_start + old_count)
		idx_t old_start = 0;
		idx_t old_count = 0;
		//! The merged row groups in the order of their row ids - none for row groups that were kept as they are
		vector<Source> sources;
#ifdef DEBUG
		//! The row ids the rows of a merge had, to check the record against
		vector<row_t> old_ids;
#endif

		//! Adds a merged row group, once the rows the merge kept of it are set
		void AddSource(Source source);
		//! Whether any of the rows got a new row id
		bool MovedRows() const;
		//! The row ids that count rows had, from the one at the position among the rows on
		void ToOld(idx_t position, idx_t count, row_t *old_ids) const;
	};
	//! Sorted by new_start, which is also the order of the old row ids
	vector<Range> ranges;
	//! Rows from this row id on were appended after the checkpoint read the table: they keep their row ids
	idx_t old_end = 0;

	//! Adds a row group that the checkpoint wrote as it is, after the ones added so far
	void AddKept(idx_t new_start, idx_t old_start, idx_t count);
	//! Adds the rows of a merge, after the ones added so far
	void AddMerge(idx_t new_start, Range merge);
	//! Whether any row got a new row id
	bool MovedRows() const;

	//! The row id a row had before the checkpoint
	row_t ToOld(row_t new_id) const;
	//! The row ids that the rows with the row ids first_new_id, first_new_id + 1, ... had before the checkpoint
	void ToOld(idx_t first_new_id, idx_t count, row_t *old_ids) const;
	//! The row id a row has after the checkpoint - false if the checkpoint left the row out
	bool TryToNew(row_t old_id, row_t &new_id) const;
	//! Checks the record of each merge against the row ids its rows had (debug builds)
	void Verify() const;
};

//! Translates between the row ids a transaction has seen of a table and the row ids of the row groups it reads now
class RowIdTranslation {
public:
	//! The checkpoints between the two, oldest first. The translated row ids of a scan increase if the table never
	//! hands out a row id twice.
	RowIdTranslation(vector<shared_ptr<const RowIdRenumbering>> steps, bool increasing);

	//! From the row groups that are read to the row ids the transaction has seen
	row_t ToPinned(row_t row_id) const;
	//! The same in place, for the first count row ids of a flat vector
	void ToPinned(Vector &row_ids, idx_t count) const;
	//! The same for the consecutive row ids first_row_id, first_row_id + 1, ...
	void ToPinned(idx_t first_row_id, idx_t count, row_t *row_ids) const;
	//! From the row ids the transaction has seen to those of the row groups that are read
	row_t FromPinned(row_t row_id) const;
	//! The same for count row ids, into a flat vector - row ids of rows the transaction inserted stay as they are
	void FromPinned(Vector &row_ids, idx_t count, Vector &result) const;
	//! Whether translated row ids of consecutive rows are in the order of the rows, where they have to be
	bool IsIncreasing(const row_t *row_ids, idx_t count) const;
	//! Sets [first, end) to cover the translated row ids of the rows first_row_id to last_row_id - false if unknown
	bool TryGetPinnedRange(idx_t first_row_id, idx_t last_row_id, idx_t &first, idx_t &end) const;

private:
	vector<shared_ptr<const RowIdRenumbering>> steps;
	bool increasing;
};

} // namespace duckdb
