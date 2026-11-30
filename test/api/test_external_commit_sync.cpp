#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

#include <atomic>
#include <chrono>
#include <thread>

using namespace duckdb;

// With background_commit_sync disabled, no task syncs for a parked COMMIT statement: it finishes once
// DuckTransactionManager::SyncCommits, called by the embedder, covers it
namespace {

idx_t ScalarValue(Connection &con, const string &query) {
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0).GetValue<idx_t>();
}

struct ExternalSyncDatabase {
	explicit ExternalSyncDatabase(const string &name) : path(TestCreatePath(name)) {
		DeleteDatabase(path);
		db = make_uniq<DuckDB>(path);
		setup = make_uniq<Connection>(*db);
		// only the calling thread runs a submitted query's tasks
		REQUIRE_NO_FAIL(setup->Query("SET threads=1"));
		REQUIRE_NO_FAIL(setup->Query("SET checkpoint_threshold='1TB'"));
		REQUIRE_NO_FAIL(setup->Query("SET background_commit_sync=false"));
		REQUIRE_NO_FAIL(setup->Query("PRAGMA disable_checkpoint_on_shutdown"));
		REQUIRE_NO_FAIL(setup->Query("CREATE TABLE t(i INTEGER)"));
		// keep another transaction open, or a commit syncs under the transaction lock
		holder = make_uniq<Connection>(*db);
		REQUIRE_NO_FAIL(holder->Query("BEGIN"));
		REQUIRE_NO_FAIL(holder->Query("SELECT count(*) FROM t"));
	}

	//! A connection in a transaction that inserted a row
	unique_ptr<Connection> Committer() {
		auto con = make_uniq<Connection>(*db);
		REQUIRE_NO_FAIL(con->Query("BEGIN"));
		REQUIRE_NO_FAIL(con->Query("INSERT INTO t VALUES (1000)"));
		return con;
	}

	DuckTransactionManager &TransactionManager() {
		auto &db_manager = DatabaseManager::Get(*setup->context);
		auto attached = db_manager.GetDatabase(db_manager.GetDefaultDatabase());
		REQUIRE(attached);
		return DuckTransactionManager::Get(*attached);
	}

	string path;
	unique_ptr<DuckDB> db;
	unique_ptr<Connection> setup;
	unique_ptr<Connection> holder;
};

//! Submits COMMIT and runs it until its task parks
unique_ptr<QueryResult> SubmitParkedCommit(Connection &con) {
	auto result = con.Submit("COMMIT");
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
	while (std::chrono::steady_clock::now() < deadline) {
		auto state = result->ExecuteTask();
		if (state == QueryResultState::BLOCKED) {
			return result;
		}
		REQUIRE(state != QueryResultState::FINISHED);
		REQUIRE(state != QueryResultState::EXECUTION_ERROR);
		REQUIRE(state != QueryResultState::READY);
	}
	FAIL("the COMMIT did not park");
	return result;
}

} // namespace

TEST_CASE("Without the sync task, a COMMIT statement parks until SyncCommits covers it", "[api][group_commit]") {
	ExternalSyncDatabase db("external_commit_sync_park.db");
	auto committer = db.Committer();
	auto commit = SubmitParkedCommit(*committer);
	REQUIRE(commit->ExecuteTask() == QueryResultState::BLOCKED);
	// published, but not durable: new snapshots stop below it
	REQUIRE(ScalarValue(*db.setup, "SELECT count(*) FROM t") == 0);

	REQUIRE(db.TransactionManager().SyncCommits());
	REQUIRE(!db.TransactionManager().SyncCommits());
	REQUIRE(ScalarValue(*db.setup, "SELECT count(*) FROM t") == 1);
	commit->Complete();
	REQUIRE_NO_FAIL(*commit);
	REQUIRE(ScalarValue(*committer, "SELECT count(*) FROM t") == 1);
}

TEST_CASE("Without the sync task, a synchronous COMMIT waits for SyncCommits", "[api][group_commit]") {
	ExternalSyncDatabase db("external_commit_sync_blocking.db");
	auto committer = db.Committer();
	std::atomic<bool> committed {false};
	bool commit_failed = false;
	std::thread commit_thread([&]() {
		commit_failed = committer->Query("COMMIT")->HasError();
		committed = true;
	});
	std::this_thread::sleep_for(std::chrono::milliseconds(100));
	REQUIRE(!committed);
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
	while (!committed && std::chrono::steady_clock::now() < deadline) {
		db.TransactionManager().SyncCommits();
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	commit_thread.join();
	REQUIRE(!commit_failed);
	REQUIRE(ScalarValue(*db.setup, "SELECT count(*) FROM t") == 1);
}

TEST_CASE("A checkpoint syncs for a parked COMMIT that nobody syncs", "[api][group_commit]") {
	ExternalSyncDatabase db("external_commit_sync_checkpoint.db");
	auto committer = db.Committer();
	auto commit = SubmitParkedCommit(*committer);
	// the checkpoint drains the WAL before replacing it: it syncs for the parked commit instead of waiting for it
	REQUIRE_NO_FAIL(db.setup->Query("CHECKPOINT"));
	REQUIRE(ScalarValue(*db.setup, "SELECT count(*) FROM t") == 1);
	commit->Complete();
	REQUIRE_NO_FAIL(*commit);
}

TEST_CASE("A failed SyncCommits fails the parked COMMIT", "[api][group_commit]") {
	ExternalSyncDatabase db("external_commit_sync_failure.db");
	auto committer = db.Committer();
	auto commit = SubmitParkedCommit(*committer);
	REQUIRE_NO_FAIL(db.setup->Query("SET debug_force_wal_fsync_failure=true"));
	REQUIRE(db.TransactionManager().SyncCommits());
	commit->Complete();
	REQUIRE(commit->HasError());
	// the database is invalidated
	REQUIRE_FAIL(db.setup->Query("SELECT count(*) FROM t"));
}

TEST_CASE("An abandoned parked COMMIT syncs for itself when nobody else does", "[api][group_commit]") {
	ExternalSyncDatabase db("external_commit_sync_abandoned.db");
	auto committer = db.Committer();
	auto commit = SubmitParkedCommit(*committer);
	REQUIRE(ScalarValue(*db.setup, "SELECT count(*) FROM t") == 0);
	commit.reset();
	REQUIRE(ScalarValue(*committer, "SELECT count(*) FROM t") == 1);
	REQUIRE(ScalarValue(*db.setup, "SELECT count(*) FROM t") == 1);
}

TEST_CASE("COMMIT statements alongside an outside syncer and checkpoints", "[api][group_commit]") {
	constexpr idx_t COMMITTERS = 4;
	constexpr idx_t COMMITS = 100;
	ExternalSyncDatabase db("external_commit_sync_concurrent.db");
	REQUIRE_NO_FAIL(db.setup->Query("SET threads=4"));
	std::atomic<bool> stop {false};
	mutex error_lock;
	vector<string> errors;
	auto record = [&](const string &error) {
		lock_guard<mutex> guard(error_lock);
		errors.push_back(error);
	};
	std::thread syncer([&]() {
		while (!stop) {
			if (!db.TransactionManager().SyncCommits()) {
				std::this_thread::sleep_for(std::chrono::microseconds(100));
			}
		}
	});
	std::thread checkpointer([&]() {
		Connection con(*db.db);
		while (!stop) {
			auto result = con.Query("CHECKPOINT");
			if (result->HasError()) {
				record("CHECKPOINT: " + result->GetError());
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
		}
	});
	vector<std::thread> committers;
	for (idx_t c = 0; c < COMMITTERS; c++) {
		committers.emplace_back([&, c]() {
			Connection con(*db.db);
			for (idx_t i = 0; i < COMMITS; i++) {
				auto value = to_string(c * COMMITS + i);
				for (auto &query : {string("BEGIN"), "INSERT INTO t VALUES (" + value + ")", string("COMMIT")}) {
					auto result = con.Query(query);
					if (result->HasError()) {
						record(query + ": " + result->GetError());
						return;
					}
				}
				// read-your-writes: the next transaction sees the commit
				auto count = con.Query("SELECT count(*) FROM t WHERE i = " + value);
				if (count->HasError() || count->Collection().GetValue(0, 0).GetValue<idx_t>() != 1) {
					record("commit " + value + " not visible to its connection");
				}
			}
		});
	}
	for (auto &committer : committers) {
		committer.join();
	}
	stop = true;
	syncer.join();
	checkpointer.join();
	INFO(StringUtil::Join(errors, "\n"));
	REQUIRE(errors.empty());
	REQUIRE(ScalarValue(*db.setup, "SELECT count(*) FROM t") == COMMITTERS * COMMITS);
}
