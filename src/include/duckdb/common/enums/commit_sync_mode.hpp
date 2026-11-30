//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/commit_sync_mode.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"

namespace duckdb {

//! Which thread syncs the WAL for a COMMIT statement that needs a sync
enum class CommitSyncMode : uint8_t {
	//! The thread that runs the COMMIT
	CALLER = 0,
	//! A background task on the async pool, while the COMMIT's task is parked
	BACKGROUND = 1
};

} // namespace duckdb
