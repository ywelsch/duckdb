#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/storage/block_manager.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/metadata/metadata_manager.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "test_helpers.hpp"

using namespace duckdb;

namespace {

enum class Corruption { FIELD_ID, TUPLE_COUNT };

idx_t SkipVarInt(data_ptr_t ptr) {
	idx_t len = 1;
	while (ptr[len - 1] & 0x80) {
		len++;
	}
	return len;
}

// Corrupts the persisted metadata of a column in a row group, so loading that column fails while the rest of the table
// stays readable. FIELD_ID makes deserialization fail. TUPLE_COUNT changes the tuple count of the first data pointer
// by one, so the column deserializes fine but its count does not match the row group.
void CorruptColumnMetadata(Connection &con, const string &table_name, idx_t row_group_idx, idx_t column_idx,
                           Corruption corruption) {
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	auto &table = Catalog::GetEntry<TableCatalogEntry>(
	                  *con.context, QualifiedName(Identifier("db1"), DEFAULT_SCHEMA, Identifier(table_name)))
	                  .Cast<DuckTableEntry>();
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	auto row_group = collection.GetRowGroup(NumericCast<int64_t>(row_group_idx));
	auto column_pointer = row_group->GetColumnStartPointers()[column_idx];

	auto &metadata_manager = collection.GetMetadataManager();
	auto metadata_pointer = metadata_manager.FromDiskPointer(column_pointer);
	auto handle = metadata_manager.Pin(metadata_pointer);
	auto column_start = handle.handle.GetDataMutable() +
	                    metadata_pointer.index * metadata_manager.GetMetadataBlockSize() + column_pointer.offset;
	// the first property of an INTEGER column is "data_pointers"
	REQUIRE(Load<uint16_t>(column_start) == 100);
	if (corruption == Corruption::FIELD_ID) {
		Store<uint16_t>(61352, column_start);
	} else {
		auto ptr = column_start + sizeof(uint16_t);
		// the data_pointers list count, then the first data pointer (row_start is only written by old versions)
		ptr += SkipVarInt(ptr);
		if (Load<uint16_t>(ptr) == 100) {
			ptr += sizeof(uint16_t);
			ptr += SkipVarInt(ptr);
		}
		REQUIRE(Load<uint16_t>(ptr) == 101);
		ptr += sizeof(uint16_t);
		*ptr ^= 1;
	}
	collection.GetBlockManager().Write(handle.handle.GetFileBuffer(), column_pointer.GetBlockId());
	REQUIRE_NO_FAIL(con.Query("COMMIT"));
}

void RequireValue(Connection &con, const string &query, const Value &expected) {
	auto result = con.Query(query);
	REQUIRE(CHECK_COLUMN(result, 0, {expected}));
}

// A table with a PRIMARY KEY keeps row groups with deletes unvacuumed on v1.5 storage, because their row ids cannot be
// changed there. After upgrading to v2.0 storage, vacuum can remap the index, so it drops or merges those row groups,
// which reads their columns.
void TestVacuumAfterUpgrade(const string &name, const string &delete_condition, idx_t corrupt_row_group,
                            int64_t expected_count, int64_t expected_sum,
                            Corruption corruption = Corruption::FIELD_ID) {
	auto path = TestCreatePath(name + ".db");
	DeleteDatabase(path);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET GLOBAL force_column_metadata_reuse=true"));

	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS db1 (STORAGE_VERSION 'v1.5.0')"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE db1.t (id INTEGER PRIMARY KEY, v INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO db1.t SELECT i, i FROM range(500000) r(i)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE db1.other (i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT db1"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM db1.t WHERE " + delete_condition));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT db1"));
	REQUIRE_NO_FAIL(con.Query("DETACH db1"));

	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS db1"));
	CorruptColumnMetadata(con, "t", corrupt_row_group, 1, corruption);
	REQUIRE_NO_FAIL(con.Query("DETACH db1"));

	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS db1 (STORAGE_VERSION 'v2.0.0')"));
	REQUIRE_FAIL(con.Query("SELECT SUM(v) FROM db1.t"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO db1.other VALUES (1)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT db1"));
	// the row group must still be skipped by a later checkpoint of the same attached database
	REQUIRE_NO_FAIL(con.Query("INSERT INTO db1.other VALUES (0)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT db1"));
	REQUIRE_NO_FAIL(con.Query("DETACH db1"));

	REQUIRE_NO_FAIL(con.Query("ATTACH '" + path + "' AS db1"));
	RequireValue(con, "SELECT tags['storage_version'] FROM duckdb_databases() WHERE database_name = 'db1'",
	             Value("v2.0.0+"));
	RequireValue(con, "SELECT COUNT(*) FROM db1.t", Value::BIGINT(expected_count));
	RequireValue(con, "SELECT SUM(id) FROM db1.t", Value::HUGEINT(expected_sum));
	REQUIRE_FAIL(con.Query("SELECT SUM(v) FROM db1.t"));
	RequireValue(con, "SELECT id FROM db1.t WHERE id = 400000", Value::INTEGER(400000));
	REQUIRE_FAIL(con.Query("INSERT INTO db1.t VALUES (400000, 0)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO db1.other VALUES (2)"));
	REQUIRE_NO_FAIL(con.Query("CHECKPOINT db1"));
	RequireValue(con, "SELECT SUM(i) FROM db1.other", Value::HUGEINT(3));
	REQUIRE_NO_FAIL(con.Query("DETACH db1"));
	DeleteDatabase(path);
}

} // namespace

TEST_CASE("Vacuum keeps an empty row group with unreadable column metadata", "[storage]") {
	// deletes all of row group 1 (ids 122880..245759), which vacuum then drops on v2.0
	TestVacuumAfterUpgrade("vacuum_unreadable_empty_row_group", "id >= 122880 AND id < 245760", 1, 377120,
	                       102350569840);
}

TEST_CASE("Vacuum keeps an empty row group whose column count does not match", "[storage]") {
	// the column loads, but fails the count check, which must not leave it cached as loaded for the next checkpoint
	TestVacuumAfterUpgrade("vacuum_count_mismatch_empty_row_group", "id >= 122880 AND id < 245760", 1, 377120,
	                       102350569840, Corruption::TUPLE_COUNT);
}
