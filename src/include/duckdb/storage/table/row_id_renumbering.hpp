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

//! Where a checkpoint that merged row groups moved their rows. The row ids of all other rows stay as they are,
//! unless the storage cannot have gaps between row ids: there the checkpoint then moves the row groups together.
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
	//! The rows of one merge: they got the row ids new_start, new_start + 1, ... in the order of their old row ids
	struct Run {
		idx_t new_start = 0;
		idx_t kept = 0;
		//! The merged row groups, in the order of their row ids
		vector<Source> sources;
#ifdef DUCKDB_VERIFY_ROW_ID_RENUMBERING
		vector<row_t> old_ids;
#endif

		//! Whether the merge gave any row a new row id
		bool MovedRows() const;
	};
	//! Rows that the checkpoint moved as a whole after the merges, to number the rows without gaps
	struct Shift {
		idx_t new_start;
		//! The row id of the first of the rows after the merges
		idx_t merged_start;
		idx_t count;
	};
	//! Sorted by new_start, which is also the order of the old row ids
	vector<Run> runs;
	//! Set where row ids cannot have gaps: shifts then holds all rows the checkpoint wrote, sorted by new_start
	bool dense = false;
	vector<Shift> shifts;

	//! Records that the checkpoint wrote rows with the row ids new_start, new_start + 1, ...
	void AddShift(idx_t new_start, idx_t merged_start, idx_t count);

	//! The row id a row had before the checkpoint
	row_t ToOld(row_t new_id) const;
	//! The row ids that the rows with the row ids first_new_id, first_new_id + 1, ... had before the checkpoint
	void ToOld(idx_t first_new_id, idx_t count, row_t *old_ids) const;
	//! The row id a row has after the checkpoint - false if the checkpoint left the row out
	bool TryToNew(row_t old_id, row_t &new_id) const;
	//! Checks the record of a merge against the list of the old row ids it was built from
	void Verify() const;

	//! As ToOld and TryToNew, for the row ids the rows have after the merges and before they are moved together
	row_t MergedToOld(row_t merged_id) const;
	void MergedToOld(idx_t first_merged_id, idx_t count, row_t *old_ids) const;
	bool TryToMerged(row_t old_id, row_t &merged_id) const;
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
