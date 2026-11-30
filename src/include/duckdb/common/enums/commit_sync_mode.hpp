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
	//! The thread that runs the COMMIT; behind another commit's sync, it parks and is covered or leads the next one
	CALLER = 0,
	//! A background task on the async pool, while the COMMIT's task is parked
	BACKGROUND = 1,
	//! The embedder, through DuckTransactionManager::SyncCommits, while the COMMIT's task is parked
	EXTERNAL = 2
};

} // namespace duckdb
