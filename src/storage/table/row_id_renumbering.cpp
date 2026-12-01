#include "duckdb/storage/table/row_id_renumbering.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/vector.hpp"

#include <algorithm>

namespace duckdb {

row_t RowIdRenumbering::ToOld(row_t new_id) const {
	const auto id = UnsafeNumericCast<idx_t>(new_id);
	// the last run that starts at or before the row id
	auto entry = std::upper_bound(runs.begin(), runs.end(), id,
	                              [](idx_t value, const Run &run) { return value < run.new_start; });
	if (entry == runs.begin()) {
		return new_id;
	}
	--entry;
	const auto offset = id - entry->new_start;
	if (offset >= entry->old_ids.size()) {
		return new_id;
	}
	return entry->old_ids[offset];
}

bool RowIdRenumbering::TryToNew(row_t old_id, row_t &new_id) const {
	const auto id = UnsafeNumericCast<idx_t>(old_id);
	auto entry = std::upper_bound(runs.begin(), runs.end(), id,
	                              [](idx_t value, const Run &run) { return value < run.old_begin; });
	if (entry != runs.begin()) {
		--entry;
		if (id < entry->old_end) {
			auto row = std::lower_bound(entry->old_ids.begin(), entry->old_ids.end(), old_id);
			if (row == entry->old_ids.end() || *row != old_id) {
				return false;
			}
			new_id =
			    UnsafeNumericCast<row_t>(entry->new_start + UnsafeNumericCast<idx_t>(row - entry->old_ids.begin()));
			return true;
		}
	}
	new_id = old_id;
	return true;
}

RowIdTranslation::RowIdTranslation(vector<shared_ptr<const RowIdRenumbering>> steps_p, bool increasing_p)
    : steps(std::move(steps_p)), increasing(increasing_p) {
}

row_t RowIdTranslation::ToPinned(row_t row_id) const {
	for (idx_t i = steps.size(); i > 0; i--) {
		row_id = steps[i - 1]->ToOld(row_id);
	}
	return row_id;
}

void RowIdTranslation::ToPinned(Vector &row_ids, idx_t count) const {
	D_ASSERT(row_ids.GetVectorType() == VectorType::FLAT_VECTOR);
	auto data = FlatVector::GetDataMutable<row_t>(row_ids);
	for (idx_t i = 0; i < count; i++) {
		data[i] = ToPinned(data[i]);
	}
}

void RowIdTranslation::VerifyIncreasing(Vector &row_ids, idx_t count) const {
	if (!increasing) {
		return;
	}
	auto data = FlatVector::GetData<row_t>(row_ids);
	for (idx_t i = 1; i < count; i++) {
		if (data[i] <= data[i - 1]) {
			throw InternalException("Translated row ids %d and %d of a scan are not in the order of the rows",
			                        data[i - 1], data[i]);
		}
	}
}

bool RowIdTranslation::TryGetPinnedRange(idx_t first_row_id, idx_t last_row_id, idx_t &first, idx_t &end) const {
	if (!increasing || last_row_id < first_row_id) {
		return false;
	}
	auto pinned_first = ToPinned(UnsafeNumericCast<row_t>(first_row_id));
	auto pinned_last = ToPinned(UnsafeNumericCast<row_t>(last_row_id));
	if (pinned_last < pinned_first) {
		throw InternalException("Translated row ids %d and %d are not in the order of the rows", pinned_first,
		                        pinned_last);
	}
	first = UnsafeNumericCast<idx_t>(pinned_first);
	end = UnsafeNumericCast<idx_t>(pinned_last) + 1;
	return true;
}

row_t RowIdTranslation::FromPinned(row_t row_id) const {
	for (auto &step : steps) {
		row_t next;
		if (!step->TryToNew(row_id, next)) {
			throw InternalException("Row id %d names a row that a checkpoint removed", row_id);
		}
		row_id = next;
	}
	return row_id;
}

} // namespace duckdb
