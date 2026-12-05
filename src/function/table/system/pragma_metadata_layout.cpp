// Instrumentation only: walks the metadata of a database file and reports, for every metadata structure, how many
// bytes it takes and which metadata sub-blocks it occupies.
//
// SELECT * FROM pragma_metadata_layout('db');
//
// kind: free_list | catalog | table_stats | row_group_pointer | deletes | column
// sub_blocks: the metadata sub-blocks the structure touches, encoded as block_id | (index << 56)

#include "duckdb/function/table/system_functions.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/function/compression_info.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/storage/checkpoint/table_data_reader.hpp"
#include "duckdb/storage/data_pointer.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/metadata/metadata_reader.hpp"
#include "duckdb/storage/metadata/metadata_byte_profile.hpp"
#include "duckdb/storage/table/table_statistics.hpp"
#include "duckdb/storage/single_file_block_manager.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/persistent_table_data.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_version_manager.hpp"

namespace duckdb {

namespace {

struct LayoutRow {
	string kind;
	Value schema_name;
	Value table_name;
	Value row_group;
	Value column_index;
	Value column_type;
	Value bytes;
	vector<idx_t> sub_blocks;
	Value start_offset;
	Value segments;
	Value row_count;
	Value info;
	vector<Value> data_block_ids;
	vector<Value> data_offsets;
	vector<Value> data_sizes;
};

struct MetadataLayoutBindData : public TableFunctionData {
	Identifier db_name;
	idx_t partition = 0;
	idx_t partitions = 1;
};

struct TableWalkState {
	explicit TableWalkState(DuckTableEntry &table_p) : table(table_p) {
	}

	DuckTableEntry &table;
	unique_ptr<BoundCreateTableInfo> bound_info;
	vector<MetaBlockPointer> read_pointers;
	unique_ptr<MetadataReader> reader;
	idx_t row_group_count = 0;
	idx_t row_group_idx = 0;
};

struct MetadataLayoutState : public GlobalTableFunctionState {
	optional_ptr<AttachedDatabase> db;
	vector<reference<DuckTableEntry>> tables;
	//! rows that are ready to be emitted
	vector<LayoutRow> pending;
	idx_t pending_offset = 0;
	bool emitted_global = false;
	idx_t table_idx = 0;
	unique_ptr<TableWalkState> table_state;
	idx_t partition = 0;
	idx_t partitions = 1;
};

vector<idx_t> ToSubBlocks(const vector<MetaBlockPointer> &pointers, idx_t start = 0) {
	vector<idx_t> result;
	for (idx_t i = start; i < pointers.size(); i++) {
		result.push_back(pointers[i].block_pointer);
	}
	return result;
}

//! Row groups are split into contiguous ranges per partition, so partitions read disjoint metadata
bool InPartition(idx_t rg_idx, idx_t row_group_count, idx_t partition, idx_t partitions) {
	return rg_idx * partitions / row_group_count == partition;
}

void ReadPartitionParameters(TableFunctionBindInput &input, idx_t &partition, idx_t &partitions) {
	auto partitions_entry = input.named_parameters.find("partitions");
	if (partitions_entry != input.named_parameters.end() && !partitions_entry->second.IsNull()) {
		auto value = partitions_entry->second.GetValue<int64_t>();
		if (value < 1) {
			throw BinderException("partitions must be at least 1");
		}
		partitions = NumericCast<idx_t>(value);
	}
	auto partition_entry = input.named_parameters.find("partition");
	if (partition_entry != input.named_parameters.end() && !partition_entry->second.IsNull()) {
		auto value = partition_entry->second.GetValue<int64_t>();
		if (value < 0 || NumericCast<idx_t>(value) >= partitions) {
			throw BinderException("partition must be between 0 and partitions - 1");
		}
		partition = NumericCast<idx_t>(value);
	}
}

idx_t CountSegments(const PersistentColumnData &data) {
	idx_t result = data.pointers.size();
	for (auto &child : data.child_columns) {
		result += CountSegments(child);
	}
	return result;
}

//! The data blocks the column's segments (including those of its children) are stored in
void CollectDataBlocks(const PersistentColumnData &data, LayoutRow &row) {
	for (auto &pointer : data.pointers) {
		if (pointer.block_pointer.block_id == INVALID_BLOCK) {
			continue;
		}
		row.data_block_ids.push_back(Value::BIGINT(pointer.block_pointer.block_id));
		row.data_offsets.push_back(Value::BIGINT(pointer.block_pointer.offset));
		row.data_sizes.push_back(pointer.byte_size ? Value::BIGINT(*pointer.byte_size) : Value(LogicalType::BIGINT));
	}
	for (auto &child : data.child_columns) {
		CollectDataBlocks(child, row);
	}
}

unique_ptr<FunctionData> MetadataLayoutBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("kind");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("schema_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("row_group");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("column_index");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("column_type");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("bytes");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("sub_blocks");
	return_types.emplace_back(LogicalType::LIST(LogicalType::UBIGINT));
	names.emplace_back("start_offset");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("segments");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("row_count");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("info");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("data_block_ids");
	return_types.emplace_back(LogicalType::LIST(LogicalType::BIGINT));
	names.emplace_back("data_offsets");
	return_types.emplace_back(LogicalType::LIST(LogicalType::BIGINT));
	names.emplace_back("data_sizes");
	return_types.emplace_back(LogicalType::LIST(LogicalType::BIGINT));

	auto result = make_uniq<MetadataLayoutBindData>();
	if (input.inputs.empty()) {
		result->db_name = DatabaseManager::GetDefaultDatabase(context);
	} else {
		result->db_name = Identifier(StringValue::Get(input.inputs[0]));
	}
	ReadPartitionParameters(input, result->partition, result->partitions);
	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> MetadataLayoutInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<MetadataLayoutBindData>();
	auto result = make_uniq<MetadataLayoutState>();
	result->partition = bind_data.partition;
	result->partitions = bind_data.partitions;
	auto &catalog = Catalog::GetCatalog(context, bind_data.db_name);
	auto &attached = catalog.GetAttached();
	if (attached.IsSystem() || attached.IsTemporary() || catalog.InMemory()) {
		throw BinderException("Database \"%s\" does not have storage", bind_data.db_name.GetIdentifierName());
	}
	result->db = attached;
	catalog.ScanSchemas(context, [&](SchemaCatalogEntry &schema) {
		schema.Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type != CatalogType::TABLE_ENTRY) {
				return;
			}
			auto &table = entry.Cast<TableCatalogEntry>();
			if (!table.IsDuckTable()) {
				return;
			}
			result->tables.push_back(table.Cast<DuckTableEntry>());
		});
	});
	return std::move(result);
}

void EmitGlobal(MetadataLayoutState &state) {
	auto &storage = state.db->GetStorageManager();
	auto &block_manager = storage.GetBlockManager();
	auto &metadata_manager = block_manager.GetMetadataManager();

	// the free list chain, re-read from the header pointer
	auto &sf_block_manager = block_manager.Cast<SingleFileBlockManager>();
	MetaBlockPointer free_pointer(sf_block_manager.GetFreeListId(), 0);
	if (free_pointer.IsValid()) {
		vector<MetaBlockPointer> pointers;
		MetadataReader reader(metadata_manager, free_pointer, &pointers);
		auto free_count = reader.Read<uint64_t>();
		for (idx_t i = 0; i < free_count; i++) {
			reader.Read<block_id_t>();
		}
		auto multi_use_count = reader.Read<uint64_t>();
		for (idx_t i = 0; i < multi_use_count; i++) {
			reader.Read<block_id_t>();
			reader.Read<uint32_t>();
		}
		auto metadata_block_count = reader.Read<uint64_t>();
		for (idx_t i = 0; i < metadata_block_count; i++) {
			reader.Read<block_id_t>();
			reader.Read<idx_t>();
		}
		LayoutRow row;
		row.kind = "free_list";
		row.bytes = Value::BIGINT(NumericCast<int64_t>(reader.GetBytesRead()));
		row.sub_blocks = ToSubBlocks(pointers);
		row.info = Value(StringUtil::Format("free_blocks=%llu multi_use_blocks=%llu metadata_blocks=%llu", free_count,
		                                    multi_use_count, metadata_block_count));
		state.pending.push_back(std::move(row));
	}

	// the catalog chain, as recorded when the database was loaded
	LayoutRow row;
	row.kind = "catalog";
	row.bytes = Value::BIGINT(NumericCast<int64_t>(storage.debug_catalog_bytes));
	row.sub_blocks = ToSubBlocks(storage.debug_catalog_pointers);
	row.info = Value(StringUtil::Format("tables=%llu", state.tables.size()));
	state.pending.push_back(std::move(row));
}

//! Starts walking a table: reads the table statistics and the row group count
bool StartTable(MetadataLayoutState &state, DuckTableEntry &table) {
	auto &collection = *table.GetStorage().GetRowGroupCollection();
	auto pointer = collection.GetMetadataPointer();
	if (!pointer.IsValid()) {
		// not on disk
		return false;
	}
	auto &metadata_manager = collection.GetMetadataManager();
	auto table_state = make_uniq<TableWalkState>(table);
	table_state->reader = make_uniq<MetadataReader>(metadata_manager, pointer, &table_state->read_pointers);
	table_state->bound_info = Binder::BindCreateTableCheckpoint(table.GetInfo(), table.schema);
	TableDataReader data_reader(*table_state->reader, *table_state->bound_info, pointer);
	data_reader.ReadTableData();
	table_state->row_group_count = table_state->bound_info->data->row_group_count;

	LayoutRow row;
	row.kind = "table_stats";
	row.schema_name = Value(table.schema.name);
	row.table_name = Value(table.name);
	row.bytes = Value::BIGINT(NumericCast<int64_t>(table_state->reader->GetBytesRead()));
	row.sub_blocks = ToSubBlocks(table_state->read_pointers);
	row.start_offset = Value::BIGINT(pointer.offset);
	row.row_count = Value::BIGINT(NumericCast<int64_t>(table_state->row_group_count));
	row.info = Value(StringUtil::Format("columns=%llu", collection.GetTypes().size()));
	if (state.partition == 0) {
		state.pending.push_back(std::move(row));
	}

	state.table_state = std::move(table_state);
	return true;
}

//! Walks the next row group of the current table: its pointer, its deletes and its columns
void WalkRowGroup(MetadataLayoutState &state) {
	auto &table_state = *state.table_state;
	auto &table = table_state.table;
	auto &data_table = table.GetStorage();
	auto &collection = *data_table.GetRowGroupCollection();
	auto &block_manager = collection.GetBlockManager();
	auto &metadata_manager = collection.GetMetadataManager();
	auto &info = *data_table.GetDataTableInfo();
	auto &types = collection.GetTypes();
	auto &reader = *table_state.reader;
	auto rg_idx = table_state.row_group_idx++;

	// the row group pointer inside the table's row group list
	auto current_block = reader.GetMetaBlockPointer();
	auto pointers_before = table_state.read_pointers.size();
	auto bytes_before = reader.GetBytesRead();
	BinaryDeserializer deserializer(reader);
	deserializer.Begin();
	auto row_group_pointer = RowGroup::Deserialize(deserializer);
	deserializer.End();
	if (!InPartition(rg_idx, table_state.row_group_count, state.partition, state.partitions)) {
		return;
	}

	LayoutRow rg_row;
	rg_row.kind = "row_group_pointer";
	rg_row.schema_name = Value(table.schema.name);
	rg_row.table_name = Value(table.name);
	rg_row.row_group = Value::BIGINT(NumericCast<int64_t>(rg_idx));
	rg_row.bytes = Value::BIGINT(NumericCast<int64_t>(reader.GetBytesRead() - bytes_before));
	rg_row.sub_blocks.push_back(MetaBlockPointer(current_block.block_pointer, 0).block_pointer);
	auto new_blocks = ToSubBlocks(table_state.read_pointers, pointers_before);
	rg_row.sub_blocks.insert(rg_row.sub_blocks.end(), new_blocks.begin(), new_blocks.end());
	rg_row.start_offset = Value::BIGINT(current_block.offset);
	rg_row.row_count = Value::BIGINT(NumericCast<int64_t>(row_group_pointer.tuple_count));
	idx_t extra_blocks = row_group_pointer.extra_metadata_blocks.size();
	row_group_pointer.per_column_metadata_blocks.ForEachBlock([&](idx_t, idx_t) { extra_blocks++; });
	rg_row.info = Value(StringUtil::Format("has_metadata_blocks=%d has_per_column_metadata_blocks=%d extra_blocks=%llu",
	                                       row_group_pointer.has_metadata_blocks ? 1 : 0,
	                                       row_group_pointer.has_per_column_metadata_blocks ? 1 : 0, extra_blocks));
	state.pending.push_back(std::move(rg_row));

	// the deletes of the row group
	if (!row_group_pointer.deletes_pointers.empty()) {
		auto version_info = RowVersionManager::Deserialize(row_group_pointer.deletes_pointers[0], metadata_manager);
		LayoutRow row;
		row.kind = "deletes";
		row.schema_name = Value(table.schema.name);
		row.table_name = Value(table.name);
		row.row_group = Value::BIGINT(NumericCast<int64_t>(rg_idx));
		row.bytes = Value::BIGINT(NumericCast<int64_t>(version_info ? version_info->deserialized_bytes : 0));
		row.sub_blocks = ToSubBlocks(row_group_pointer.deletes_pointers);
		row.start_offset = Value::BIGINT(row_group_pointer.deletes_pointers[0].offset);
		state.pending.push_back(std::move(row));
	}

	// the metadata of each column
	CompressionInfo compression_info(block_manager);
	auto &catalog = info.GetDB().GetCatalog();
	for (idx_t c = 0; c < row_group_pointer.data_pointers.size(); c++) {
		auto start = row_group_pointer.data_pointers[c];
		vector<MetaBlockPointer> column_pointers;
		MetadataReader column_reader(metadata_manager, start, &column_pointers);
		BinaryDeserializer column_deserializer(column_reader);
		column_deserializer.Begin();
		column_deserializer.Set<DatabaseInstance &>(info.GetDB().GetDatabase());
		column_deserializer.Set<const CompressionInfo &>(compression_info);
		column_deserializer.Set<const LogicalType &>(types[c]);
		column_deserializer.Set<Catalog &>(catalog);
		auto persistent_data = PersistentColumnData::Deserialize(column_deserializer);
		column_deserializer.Unset<Catalog>();
		column_deserializer.Unset<LogicalType>();
		column_deserializer.Unset<const CompressionInfo>();
		column_deserializer.Unset<DatabaseInstance>();
		column_deserializer.End();

		LayoutRow row;
		row.kind = "column";
		row.schema_name = Value(table.schema.name);
		row.table_name = Value(table.name);
		row.row_group = Value::BIGINT(NumericCast<int64_t>(rg_idx));
		row.column_index = Value::BIGINT(NumericCast<int64_t>(c));
		row.column_type = Value(types[c].ToString());
		row.bytes = Value::BIGINT(NumericCast<int64_t>(column_reader.GetBytesRead()));
		for (auto &pointer : column_pointers) {
			row.sub_blocks.push_back(pointer.block_pointer);
		}
		row.start_offset = Value::BIGINT(start.offset);
		row.segments = Value::BIGINT(NumericCast<int64_t>(CountSegments(persistent_data)));
		CollectDataBlocks(persistent_data, row);
		row.row_count = Value::BIGINT(NumericCast<int64_t>(row_group_pointer.tuple_count));
		state.pending.push_back(std::move(row));
	}
}

//! Produces the next batch of rows; returns false when everything was walked
bool ProduceRows(MetadataLayoutState &state) {
	if (!state.emitted_global) {
		state.emitted_global = true;
		if (state.partition == 0) {
			EmitGlobal(state);
		}
		return true;
	}
	while (true) {
		if (state.table_state) {
			if (state.table_state->row_group_idx < state.table_state->row_group_count) {
				WalkRowGroup(state);
				return true;
			}
			state.table_state.reset();
		}
		if (state.table_idx >= state.tables.size()) {
			return false;
		}
		auto &table = state.tables[state.table_idx++].get();
		if (StartTable(state, table)) {
			return true;
		}
	}
}

void MetadataLayoutFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<MetadataLayoutState>();
	idx_t count = 0;
	while (count < STANDARD_VECTOR_SIZE) {
		if (state.pending_offset >= state.pending.size()) {
			state.pending.clear();
			state.pending_offset = 0;
			if (!ProduceRows(state)) {
				break;
			}
			continue;
		}
		auto &row = state.pending[state.pending_offset++];
		output.data[0].Append(Value(row.kind));
		output.data[1].Append(row.schema_name);
		output.data[2].Append(row.table_name);
		output.data[3].Append(row.row_group);
		output.data[4].Append(row.column_index);
		output.data[5].Append(row.column_type);
		output.data[6].Append(row.bytes);
		vector<Value> sub_blocks;
		for (auto &sub_block : row.sub_blocks) {
			sub_blocks.push_back(Value::UBIGINT(sub_block));
		}
		output.data[7].Append(Value::LIST(LogicalType::UBIGINT, std::move(sub_blocks)));
		output.data[8].Append(row.start_offset);
		output.data[9].Append(row.segments);
		output.data[10].Append(row.row_count);
		output.data[11].Append(row.info);
		output.data[12].Append(Value::LIST(LogicalType::BIGINT, std::move(row.data_block_ids)));
		output.data[13].Append(Value::LIST(LogicalType::BIGINT, std::move(row.data_offsets)));
		output.data[14].Append(Value::LIST(LogicalType::BIGINT, std::move(row.data_sizes)));
		count++;
	}
}

//===--------------------------------------------------------------------===//
// pragma_metadata_bytes: bytes per serialized property path
//===--------------------------------------------------------------------===//
// SELECT * FROM pragma_metadata_bytes('db', row_group_sample := 10);
// root: catalog | free_list | table_stats | row_group_pointer | deletes | column:<type id>
// path '' is the root itself: bytes = all its structures, occurrences = how many there are
// bytes of a path include its nested paths; with row_group_sample N, only every Nth row group's columns and
// deletes are read (scale those roots by N)

struct MetadataBytesBindData : public TableFunctionData {
	Identifier db_name;
	idx_t row_group_sample = 1;
	idx_t partition = 0;
	idx_t partitions = 1;
};

struct MetadataBytesRow {
	string root;
	string path;
	idx_t depth;
	idx_t bytes;
	idx_t occurrences;
};

struct MetadataBytesState : public GlobalTableFunctionState {
	vector<MetadataBytesRow> rows;
	idx_t offset = 0;
	idx_t row_group_sample = 1;
};

unique_ptr<FunctionData> MetadataBytesBind(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("root");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("path");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("depth");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("bytes");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("occurrences");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("row_group_sample");
	return_types.emplace_back(LogicalType::BIGINT);

	auto result = make_uniq<MetadataBytesBindData>();
	if (input.inputs.empty()) {
		result->db_name = DatabaseManager::GetDefaultDatabase(context);
	} else {
		result->db_name = Identifier(StringValue::Get(input.inputs[0]));
	}
	auto sample = input.named_parameters.find("row_group_sample");
	if (sample != input.named_parameters.end() && !sample->second.IsNull()) {
		auto value = sample->second.GetValue<int64_t>();
		if (value < 1) {
			throw BinderException("row_group_sample must be at least 1");
		}
		result->row_group_sample = NumericCast<idx_t>(value);
	}
	ReadPartitionParameters(input, result->partition, result->partitions);
	return std::move(result);
}

void CollectProfileRows(const MetadataByteProfile &profile, vector<MetadataBytesRow> &rows) {
	for (idx_t i = 0; i < profile.nodes.size(); i++) {
		auto &node = profile.nodes[i];
		MetadataBytesRow row;
		row.root = profile.RootName(i);
		row.path = profile.Path(i);
		row.depth = profile.Depth(i);
		row.bytes = node.bytes;
		row.occurrences = node.count;
		rows.push_back(std::move(row));
	}
}

unique_ptr<GlobalTableFunctionState> MetadataBytesInit(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<MetadataBytesBindData>();
	auto result = make_uniq<MetadataBytesState>();
	result->row_group_sample = bind_data.row_group_sample;
	auto &catalog = Catalog::GetCatalog(context, bind_data.db_name);
	auto &attached = catalog.GetAttached();
	if (attached.IsSystem() || attached.IsTemporary() || catalog.InMemory()) {
		throw BinderException("Database \"%s\" does not have storage", bind_data.db_name.GetIdentifierName());
	}
	auto &storage = attached.GetStorageManager();
	auto &block_manager = storage.GetBlockManager();
	auto &metadata_manager = block_manager.GetMetadataManager();

	auto first_partition = bind_data.partition == 0;
	// the catalog, profiled while the database was loaded
	if (first_partition && storage.debug_catalog_profile) {
		CollectProfileRows(*storage.debug_catalog_profile, result->rows);
	}

	MetadataByteProfile profile;
	// the free list: a raw format, sized from its counts
	auto &sf_block_manager = block_manager.Cast<SingleFileBlockManager>();
	MetaBlockPointer free_pointer(sf_block_manager.GetFreeListId(), 0);
	if (first_partition && free_pointer.IsValid()) {
		MetadataReader reader(metadata_manager, free_pointer);
		auto free_count = reader.Read<uint64_t>();
		for (idx_t i = 0; i < free_count; i++) {
			reader.Read<block_id_t>();
		}
		auto multi_use_count = reader.Read<uint64_t>();
		for (idx_t i = 0; i < multi_use_count; i++) {
			reader.Read<block_id_t>();
			reader.Read<uint32_t>();
		}
		auto metadata_block_count = reader.Read<uint64_t>();
		profile.SetRoot("free_list");
		profile.AddManual("free_block_ids", sizeof(uint64_t) + free_count * sizeof(block_id_t), free_count);
		profile.AddManual("multi_use_block_counts",
		                  sizeof(uint64_t) + multi_use_count * (sizeof(block_id_t) + sizeof(uint32_t)), multi_use_count);
		profile.AddManual("metadata_block_masks",
		                  sizeof(uint64_t) + metadata_block_count * (sizeof(block_id_t) + sizeof(idx_t)),
		                  metadata_block_count);
		profile.AddItem(reader.GetBytesRead() + metadata_block_count * (sizeof(block_id_t) + sizeof(idx_t)));
	}

	vector<reference<DuckTableEntry>> tables;
	catalog.ScanSchemas(context, [&](SchemaCatalogEntry &schema) {
		schema.Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type != CatalogType::TABLE_ENTRY) {
				return;
			}
			auto &table = entry.Cast<TableCatalogEntry>();
			if (table.IsDuckTable()) {
				tables.push_back(table.Cast<DuckTableEntry>());
			}
		});
	});

	CompressionInfo compression_info(block_manager);
	for (auto &table_ref : tables) {
		auto &table = table_ref.get();
		auto &data_table = table.GetStorage();
		auto &collection = *data_table.GetRowGroupCollection();
		auto pointer = collection.GetMetadataPointer();
		if (!pointer.IsValid()) {
			continue;
		}
		auto &info = *data_table.GetDataTableInfo();
		auto &types = collection.GetTypes();
		auto &db_catalog = info.GetDB().GetCatalog();

		// table statistics and the row group count
		MetadataReader reader(metadata_manager, pointer);
		profile.SetReader(reader);
		profile.SetRoot("table_stats");
		auto bound_info = Binder::BindCreateTableCheckpoint(table.GetInfo(), table.schema);
		auto &columns = bound_info->Base().columns;
		{
			BinaryDeserializer stats_deserializer(reader);
			if (first_partition) {
				stats_deserializer.SetObserver(profile);
			}
			stats_deserializer.Begin();
			TableStatistics table_stats;
			table_stats.Deserialize(stats_deserializer, columns);
			stats_deserializer.End();
		}
		auto row_group_count = reader.Read<uint64_t>();
		if (first_partition) {
			profile.AddManual("row_group_count", sizeof(uint64_t));
			profile.AddItem(reader.GetBytesRead());
		}

		for (idx_t rg_idx = 0; rg_idx < row_group_count; rg_idx++) {
			// the row group pointer
			profile.SetReader(reader);
			profile.SetRoot("row_group_pointer");
			auto before = reader.GetBytesRead();
			auto in_partition = InPartition(rg_idx, row_group_count, bind_data.partition, bind_data.partitions);
			BinaryDeserializer rg_deserializer(reader);
			if (in_partition) {
				rg_deserializer.SetObserver(profile);
			}
			rg_deserializer.Begin();
			auto row_group_pointer = RowGroup::Deserialize(rg_deserializer);
			rg_deserializer.End();
			if (!in_partition) {
				continue;
			}
			profile.AddItem(reader.GetBytesRead() - before);
			if (rg_idx % bind_data.row_group_sample != 0) {
				continue;
			}

			// the deletes
			if (!row_group_pointer.deletes_pointers.empty()) {
				auto version_info =
				    RowVersionManager::Deserialize(row_group_pointer.deletes_pointers[0], metadata_manager);
				profile.SetRoot("deletes");
				profile.AddItem(version_info ? version_info->deserialized_bytes : 0);
			}

			// the column metadata
			for (idx_t c = 0; c < row_group_pointer.data_pointers.size(); c++) {
				MetadataReader column_reader(metadata_manager, row_group_pointer.data_pointers[c]);
				profile.SetReader(column_reader);
				profile.SetRoot("column:" + LogicalTypeIdToString(types[c].id()));
				BinaryDeserializer column_deserializer(column_reader);
				column_deserializer.SetObserver(profile);
				column_deserializer.Begin();
				column_deserializer.Set<DatabaseInstance &>(info.GetDB().GetDatabase());
				column_deserializer.Set<const CompressionInfo &>(compression_info);
				column_deserializer.Set<const LogicalType &>(types[c]);
				column_deserializer.Set<Catalog &>(db_catalog);
				auto persistent_data = PersistentColumnData::Deserialize(column_deserializer);
				column_deserializer.Unset<Catalog>();
				column_deserializer.Unset<LogicalType>();
				column_deserializer.Unset<const CompressionInfo>();
				column_deserializer.Unset<DatabaseInstance>();
				column_deserializer.End();
				profile.AddItem(column_reader.GetBytesRead());
			}
		}
	}
	CollectProfileRows(profile, result->rows);
	return std::move(result);
}

void MetadataBytesFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<MetadataBytesState>();
	idx_t count = 0;
	while (state.offset < state.rows.size() && count < STANDARD_VECTOR_SIZE) {
		auto &row = state.rows[state.offset++];
		output.data[0].Append(Value(row.root));
		output.data[1].Append(Value(row.path));
		output.data[2].Append(Value::BIGINT(NumericCast<int64_t>(row.depth)));
		output.data[3].Append(Value::BIGINT(NumericCast<int64_t>(row.bytes)));
		output.data[4].Append(Value::BIGINT(NumericCast<int64_t>(row.occurrences)));
		output.data[5].Append(Value::BIGINT(NumericCast<int64_t>(state.row_group_sample)));
		count++;
	}
}

} // namespace

void PragmaMetadataLayout::RegisterFunction(BuiltinFunctions &set) {
	TableFunctionSet metadata_bytes("pragma_metadata_bytes");
	TableFunction bytes_default({}, MetadataBytesFunction, MetadataBytesBind, MetadataBytesInit);
	bytes_default.GetSignature().AddKeywordOnly("row_group_sample", LogicalType::BIGINT, Value::BIGINT(1));
	bytes_default.GetSignature().AddKeywordOnly("partition", LogicalType::BIGINT, Value::BIGINT(0));
	bytes_default.GetSignature().AddKeywordOnly("partitions", LogicalType::BIGINT, Value::BIGINT(1));
	metadata_bytes.AddFunction(bytes_default);
	TableFunction bytes_db(FunctionSignature().AddPositionalOnly("database", LogicalType::VARCHAR),
	                       MetadataBytesFunction, MetadataBytesBind, MetadataBytesInit);
	bytes_db.GetSignature().AddKeywordOnly("row_group_sample", LogicalType::BIGINT, Value::BIGINT(1));
	bytes_db.GetSignature().AddKeywordOnly("partition", LogicalType::BIGINT, Value::BIGINT(0));
	bytes_db.GetSignature().AddKeywordOnly("partitions", LogicalType::BIGINT, Value::BIGINT(1));
	metadata_bytes.AddFunction(bytes_db);
	metadata_bytes.ApplyToFunctions([](TableFunction &function) { function.stability = FunctionStability::VOLATILE; });
	set.AddFunction(metadata_bytes);

	TableFunctionSet metadata_layout("pragma_metadata_layout");
	TableFunction layout_default({}, MetadataLayoutFunction, MetadataLayoutBind, MetadataLayoutInit);
	layout_default.GetSignature().AddKeywordOnly("partition", LogicalType::BIGINT, Value::BIGINT(0));
	layout_default.GetSignature().AddKeywordOnly("partitions", LogicalType::BIGINT, Value::BIGINT(1));
	metadata_layout.AddFunction(layout_default);
	TableFunction layout_db(FunctionSignature().AddPositionalOnly("database", LogicalType::VARCHAR),
	                        MetadataLayoutFunction, MetadataLayoutBind, MetadataLayoutInit);
	layout_db.GetSignature().AddKeywordOnly("partition", LogicalType::BIGINT, Value::BIGINT(0));
	layout_db.GetSignature().AddKeywordOnly("partitions", LogicalType::BIGINT, Value::BIGINT(1));
	metadata_layout.AddFunction(layout_db);
	metadata_layout.ApplyToFunctions([](TableFunction &function) { function.stability = FunctionStability::VOLATILE; });
	set.AddFunction(metadata_layout);
}

} // namespace duckdb
