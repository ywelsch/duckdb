#include "duckdb/storage/table/row_id_renumbering.hpp"

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/vector.hpp"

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

bool RowIdRenumbering::Run::MovedRows() const {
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

//! The last run that starts at or before the new row id, if the row id is one of its rows
static optional_ptr<const RowIdRenumbering::Run> FindRunOfNewId(const vector<RowIdRenumbering::Run> &runs, idx_t id) {
	auto entry = std::upper_bound(runs.begin(), runs.end(), id,
	                              [](idx_t value, const RowIdRenumbering::Run &run) { return value < run.new_start; });
	if (entry == runs.begin()) {
		return nullptr;
	}
	--entry;
	if (id - entry->new_start >= entry->kept) {
		return nullptr;
	}
	return &*entry;
}

//! The merged row group of the run that holds the row at the position among the kept rows of the run
static const RowIdRenumbering::Source &FindSourceOfRank(const RowIdRenumbering::Run &run, idx_t rank) {
	auto entry = std::upper_bound(
	    run.sources.begin(), run.sources.end(), rank,
	    [](idx_t value, const RowIdRenumbering::Source &source) { return value < source.kept_before; });
	D_ASSERT(entry != run.sources.begin());
	--entry;
	// row groups of which no row was kept share kept_before with the next one, which upper_bound steps over
	D_ASSERT(rank - entry->kept_before < entry->kept);
	return *entry;
}

row_t RowIdRenumbering::ToOld(row_t new_id) const {
	const auto id = UnsafeNumericCast<idx_t>(new_id);
	auto run = FindRunOfNewId(runs, id);
	if (!run) {
		return new_id;
	}
	const auto rank = id - run->new_start;
	auto &source = FindSourceOfRank(*run, rank);
	return UnsafeNumericCast<row_t>(source.old_start + source.Select(rank - source.kept_before));
}

void RowIdRenumbering::ToOld(idx_t first_new_id, idx_t count, row_t *old_ids) const {
	idx_t done = 0;
	// the first run that ends after the first row id
	auto run = std::upper_bound(runs.begin(), runs.end(), first_new_id,
	                            [](idx_t value, const Run &entry) { return value < entry.new_start + entry.kept; });
	while (done < count) {
		const auto id = first_new_id + done;
		if (run == runs.end() || id < run->new_start) {
			// rows that no merge moved, up to the next run
			const auto unmoved_end = run == runs.end() ? first_new_id + count : run->new_start;
			const auto unmoved = MinValue<idx_t>(count - done, unmoved_end - id);
			for (idx_t i = 0; i < unmoved; i++) {
				old_ids[done + i] = UnsafeNumericCast<row_t>(id + i);
			}
			done += unmoved;
			continue;
		}
		// walk the kept rows of the run from the first row id on
		auto rank = id - run->new_start;
		auto source = &FindSourceOfRank(*run, rank);
		auto offset = source->Select(rank - source->kept_before);
		auto word = offset / 64;
		// the kept rows of the block from the row on
		auto bits = source->kept_mask[word] & ~((uint64_t(1) << (offset % 64)) - 1);
		while (done < count && rank < run->kept) {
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
			old_ids[done++] =
			    UnsafeNumericCast<row_t>(source->old_start + word * 64 + CountZeros<uint64_t>::Trailing(bits));
			bits &= bits - 1;
			rank++;
		}
		if (rank == run->kept) {
			++run;
		}
	}
}

bool RowIdRenumbering::TryToNew(row_t old_id, row_t &new_id) const {
	const auto id = UnsafeNumericCast<idx_t>(old_id);
	// the last run whose first merged row group starts at or before the row id
	auto run = std::upper_bound(runs.begin(), runs.end(), id,
	                            [](idx_t value, const Run &entry) { return value < entry.sources.front().old_start; });
	if (run != runs.begin()) {
		--run;
		auto &last_source = run->sources.back();
		if (id < last_source.old_start + last_source.count) {
			// within the row groups of the merge: either a kept row, a row that was left out, or no row at all
			auto source = std::upper_bound(run->sources.begin(), run->sources.end(), id,
			                               [](idx_t value, const Source &entry) { return value < entry.old_start; });
			--source;
			idx_t rank;
			if (id - source->old_start >= source->count || !source->TryGetRank(id - source->old_start, rank)) {
				return false;
			}
			new_id = UnsafeNumericCast<row_t>(run->new_start + source->kept_before + rank);
			return true;
		}
	}
	new_id = old_id;
	return true;
}

void RowIdRenumbering::Verify() const {
#ifdef DUCKDB_VERIFY_ROW_ID_RENUMBERING
	for (auto &run : runs) {
		if (run.kept != run.old_ids.size()) {
			throw InternalException("Row id renumbering: %d kept rows recorded for %d row ids", run.kept,
			                        run.old_ids.size());
		}
		vector<row_t> sequence(run.kept);
		ToOld(run.new_start, run.kept, sequence.data());
		for (idx_t k = 0; k < run.kept; k++) {
			const auto new_id = UnsafeNumericCast<row_t>(run.new_start + k);
			row_t translated;
			if (ToOld(new_id) != run.old_ids[k] || sequence[k] != run.old_ids[k] ||
			    !TryToNew(run.old_ids[k], translated) || translated != new_id) {
				throw InternalException("Row id renumbering: row %d of the merge at %d does not translate both ways", k,
				                        run.new_start);
			}
		}
		// every row id of the merged row groups that is not a kept row was left out
		idx_t next_kept = 0;
		for (auto &source : run.sources) {
			for (idx_t offset = 0; offset < source.count; offset++) {
				const auto old_id = UnsafeNumericCast<row_t>(source.old_start + offset);
				if (next_kept < run.old_ids.size() && run.old_ids[next_kept] == old_id) {
					next_kept++;
					continue;
				}
				row_t translated;
				if (TryToNew(old_id, translated)) {
					throw InternalException("Row id renumbering: removed row %d translates to %d", old_id, translated);
				}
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

void RowIdTranslation::ToPinned(idx_t first_row_id, idx_t count, Vector &row_ids) const {
	D_ASSERT(row_ids.GetVectorType() == VectorType::FLAT_VECTOR);
	ToPinned(first_row_id, count, FlatVector::GetDataMutable<row_t>(row_ids));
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
