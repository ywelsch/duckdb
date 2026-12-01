#include "duckdb/storage/table/row_id_renumbering.hpp"

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"

#include <algorithm>
#include <bitset>

namespace duckdb {

static idx_t CountBits(uint64_t bits) {
	return std::bitset<64>(bits).count();
}

RowIdRenumbering::Source::Source(idx_t old_start_p, idx_t count_p) : old_start(old_start_p), count(count_p) {
	kept_mask.resize((count + 63) / 64, 0);
}

void RowIdRenumbering::Source::Finalize(idx_t kept_before_p) {
	kept_before = kept_before_p;
	kept_until.resize(kept_mask.size());
	kept = 0;
	for (idx_t word = 0; word < kept_mask.size(); word++) {
		kept_until[word] = UnsafeNumericCast<uint32_t>(kept);
		kept += CountBits(kept_mask[word]);
	}
}

bool RowIdRenumbering::Source::TryGetRank(idx_t offset, idx_t &rank) const {
	const auto word = offset / 64;
	const auto bit = uint64_t(1) << (offset % 64);
	if (!(kept_mask[word] & bit)) {
		return false;
	}
	rank = kept_until[word] + CountBits(kept_mask[word] & (bit - 1));
	return true;
}

idx_t RowIdRenumbering::Source::Select(idx_t rank) const {
	D_ASSERT(rank < kept);
	// the last block of 64 rows with at most rank kept rows before it
	auto block = std::upper_bound(kept_until.begin(), kept_until.end(), rank);
	const auto word = UnsafeNumericCast<idx_t>(block - kept_until.begin()) - 1;
	auto bits = kept_mask[word];
	for (idx_t skipped = kept_until[word]; skipped < rank; skipped++) {
		bits &= bits - 1;
	}
	return word * 64 + CountZeros<uint64_t>::Trailing(bits);
}

void RowIdRenumbering::Range::AddSource(Source source) {
	source.Finalize(count);
	count += source.kept;
	if (sources.empty()) {
		old_start = source.old_start;
	}
	old_count = source.old_start + source.count - old_start;
	sources.push_back(std::move(source));
}

bool RowIdRenumbering::Range::MovedRows() const {
	if (sources.empty()) {
		return new_start != old_start;
	}
	// nothing moved if every row of the first row groups was kept, up to the last kept row
	idx_t expected_start = new_start;
	for (auto &source : sources) {
		if (source.kept == 0) {
			continue;
		}
		if (source.old_start != expected_start || source.Select(source.kept - 1) != source.kept - 1) {
			return true;
		}
		expected_start += source.kept;
	}
	return false;
}

void RowIdRenumbering::Range::ToOld(idx_t position, idx_t row_count, row_t *old_ids) const {
	if (sources.empty()) {
		for (idx_t i = 0; i < row_count; i++) {
			old_ids[i] = UnsafeNumericCast<row_t>(old_start + position + i);
		}
		return;
	}
	// the merged row group that holds the row, row groups without kept rows share kept_before with the next one
	auto source = std::upper_bound(sources.begin(), sources.end(), position,
	                               [](idx_t value, const Source &entry) { return value < entry.kept_before; });
	--source;
	// walk the kept rows from the row on
	auto offset = source->Select(position - source->kept_before);
	auto word = offset / 64;
	auto bits = source->kept_mask[word] & ~((uint64_t(1) << (offset % 64)) - 1);
	for (idx_t i = 0; i < row_count; i++) {
		while (!bits) {
			word++;
			if (word == source->kept_mask.size()) {
				// the next merged row group that has kept rows
				do {
					source++;
				} while (source->kept == 0);
				word = 0;
			}
			bits = source->kept_mask[word];
		}
		old_ids[i] = UnsafeNumericCast<row_t>(source->old_start + word * 64 + CountZeros<uint64_t>::Trailing(bits));
		bits &= bits - 1;
	}
}

void RowIdRenumbering::AddKept(idx_t new_start, idx_t old_start, idx_t count) {
	if (!ranges.empty()) {
		auto &last = ranges.back();
		if (last.sources.empty() && last.new_start + last.count == new_start &&
		    last.old_start + last.old_count == old_start) {
			// kept like the row group before it, and moved by as much
			last.count += count;
			last.old_count += count;
			return;
		}
	}
	Range range;
	range.new_start = new_start;
	range.count = count;
	range.old_start = old_start;
	range.old_count = count;
	ranges.push_back(std::move(range));
}

void RowIdRenumbering::AddMerge(idx_t new_start, Range merge) {
	merge.new_start = new_start;
	ranges.push_back(std::move(merge));
}

bool RowIdRenumbering::MovedRows() const {
	for (auto &range : ranges) {
		if (range.MovedRows()) {
			return true;
		}
	}
	return false;
}

row_t RowIdRenumbering::ToOld(row_t new_id) const {
	const auto id = UnsafeNumericCast<idx_t>(new_id);
	// the last range that starts at or before the row id
	auto range = std::upper_bound(ranges.begin(), ranges.end(), id,
	                              [](idx_t value, const Range &entry) { return value < entry.new_start; });
	if (range == ranges.begin()) {
		return new_id;
	}
	--range;
	if (id - range->new_start >= range->count) {
		// a row that the checkpoint did not write: it was appended since
		return new_id;
	}
	row_t old_id;
	range->ToOld(id - range->new_start, 1, &old_id);
	return old_id;
}

void RowIdRenumbering::ToOld(idx_t first_new_id, idx_t count, row_t *old_ids) const {
	idx_t done = 0;
	// the first range that ends after the first row id
	auto range = std::upper_bound(ranges.begin(), ranges.end(), first_new_id, [](idx_t value, const Range &entry) {
		return value < entry.new_start + entry.count;
	});
	while (done < count) {
		const auto id = first_new_id + done;
		if (range == ranges.end() || id < range->new_start) {
			// rows that the checkpoint did not write, up to the next ones it wrote
			const auto unchanged_end = range == ranges.end() ? first_new_id + count : range->new_start;
			const auto unchanged = MinValue<idx_t>(count - done, unchanged_end - id);
			for (idx_t i = 0; i < unchanged; i++) {
				old_ids[done + i] = UnsafeNumericCast<row_t>(id + i);
			}
			done += unchanged;
			continue;
		}
		const auto position = id - range->new_start;
		const auto written = MinValue<idx_t>(count - done, range->count - position);
		range->ToOld(position, written, old_ids + done);
		done += written;
		++range;
	}
}

bool RowIdRenumbering::TryToNew(row_t old_id, row_t &new_id) const {
	const auto id = UnsafeNumericCast<idx_t>(old_id);
	if (id >= old_end) {
		new_id = old_id;
		return true;
	}
	// the last range whose rows had row ids from at or before the row id on
	auto range = std::upper_bound(ranges.begin(), ranges.end(), id,
	                              [](idx_t value, const Range &entry) { return value < entry.old_start; });
	if (range == ranges.begin()) {
		return false;
	}
	--range;
	if (id - range->old_start >= range->old_count) {
		// in a row group that the checkpoint dropped
		return false;
	}
	if (range->sources.empty()) {
		new_id = UnsafeNumericCast<row_t>(range->new_start + (id - range->old_start));
		return true;
	}
	auto source = std::upper_bound(range->sources.begin(), range->sources.end(), id,
	                               [](idx_t value, const Source &entry) { return value < entry.old_start; });
	--source;
	idx_t rank;
	if (id - source->old_start >= source->count || !source->TryGetRank(id - source->old_start, rank)) {
		// between two merged row groups, or a row that the merge left out
		return false;
	}
	new_id = UnsafeNumericCast<row_t>(range->new_start + source->kept_before + rank);
	return true;
}

void RowIdRenumbering::Verify() const {
#ifdef DEBUG
	for (auto &range : ranges) {
		if (range.sources.empty()) {
			continue;
		}
		if (range.count != range.old_ids.size()) {
			throw InternalException("Row id renumbering: %d kept rows recorded for %d row ids", range.count,
			                        range.old_ids.size());
		}
		vector<row_t> sequence(range.count);
		ToOld(range.new_start, range.count, sequence.data());
		for (idx_t k = 0; k < range.count; k++) {
			const auto new_id = UnsafeNumericCast<row_t>(range.new_start + k);
			row_t translated;
			if (ToOld(new_id) != range.old_ids[k] || sequence[k] != range.old_ids[k] ||
			    !TryToNew(range.old_ids[k], translated) || translated != new_id) {
				throw InternalException("Row id renumbering: row %d of the merge at %d does not translate both ways", k,
				                        range.new_start);
			}
		}
		// every row id of the merged row groups that is not a kept row was left out
		idx_t next_kept = 0;
		for (idx_t offset = 0; offset < range.old_count; offset++) {
			const auto old_id = UnsafeNumericCast<row_t>(range.old_start + offset);
			if (next_kept < range.old_ids.size() && range.old_ids[next_kept] == old_id) {
				next_kept++;
				continue;
			}
			row_t translated;
			if (TryToNew(old_id, translated)) {
				throw InternalException("Row id renumbering: removed row %d translates to %d", old_id, translated);
			}
		}
	}
	// the rows of the row groups that were kept as they are translate both ways, one by one and as a range
	for (auto &range : ranges) {
		if (!range.sources.empty()) {
			continue;
		}
		vector<row_t> sequence(range.count);
		ToOld(range.new_start, range.count, sequence.data());
		for (idx_t k = 0; k < range.count; k++) {
			const auto new_id = UnsafeNumericCast<row_t>(range.new_start + k);
			row_t translated;
			if (sequence[k] != UnsafeNumericCast<row_t>(range.old_start + k) || ToOld(new_id) != sequence[k] ||
			    !TryToNew(sequence[k], translated) || translated != new_id) {
				throw InternalException("Row id renumbering: row %d does not translate both ways", new_id);
			}
		}
	}
#endif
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

void RowIdTranslation::ToPinned(idx_t first_row_id, idx_t count, row_t *data) const {
	// the newest checkpoint sees consecutive row ids, the ones before it whatever that one yields
	steps.back()->ToOld(first_row_id, count, data);
	for (idx_t i = steps.size() - 1; i > 0; i--) {
		for (idx_t k = 0; k < count; k++) {
			data[k] = steps[i - 1]->ToOld(data[k]);
		}
	}
}

bool RowIdTranslation::IsIncreasing(const row_t *row_ids, idx_t count) const {
	if (!increasing) {
		return true;
	}
	for (idx_t i = 1; i < count; i++) {
		if (row_ids[i] <= row_ids[i - 1]) {
			return false;
		}
	}
	return true;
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

void RowIdTranslation::FromPinned(Vector &row_ids, idx_t count, Vector &result) const {
	auto ids = row_ids.Values<row_t>();
	auto live_ids = FlatVector::Writer<row_t>(result, count);
	for (idx_t i = 0; i < count; i++) {
		auto row_id = ids[i].GetValue();
		// the rows the transaction inserted itself are not in the row groups
		live_ids.WriteValue(row_id >= MAX_ROW_ID ? row_id : FromPinned(row_id));
	}
}

} // namespace duckdb
