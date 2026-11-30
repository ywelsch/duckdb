#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/virtual_file_system.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <thread>

using namespace duckdb;

// A commit is published before its WAL is durable. These tests check that a transaction starting in
// that window does not get to see it, and that a COMMIT statement parked in it completes
namespace {

constexpr idx_t ROW_COUNT = 5000;

//! Parks WAL fsyncs while armed, and fails them on request
class GatedFsyncFileSystem : public LocalFileSystem {
public:
	void FileSync(FileHandle &handle) override {
		if (StringUtil::Contains(handle.GetPath(), ".wal")) {
			unique_lock<mutex> guard(lock);
			if (armed) {
				parked = true;
				cv.notify_all();
				cv.wait(guard, [&]() { return released; });
				if (fail) {
					throw IOException("injected WAL fsync failure");
				}
			}
		}
		LocalFileSystem::FileSync(handle);
	}
	void Arm() {
		lock_guard<mutex> guard(lock);
		armed = true;
		parked = false;
		released = false;
		fail = false;
	}
	bool WaitUntilParked() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(60), [&]() { return parked; });
	}
	void Release(bool fail_sync = false) {
		{
			lock_guard<mutex> guard(lock);
			released = true;
			armed = false;
			fail = fail_sync;
		}
		cv.notify_all();
	}

private:
	mutex lock;
	std::condition_variable cv;
	bool armed = false;
	bool parked = false;
	bool released = false;
	bool fail = false;
};

struct GatedDatabase {
	explicit GatedDatabase(const string &name) : path(TestCreatePath(name)) {
		DeleteDatabase(path);
		auto fs = make_uniq<GatedFsyncFileSystem>();
		gate = fs.get();
		DBConfig config;
		config.file_system = make_uniq<VirtualFileSystem>(std::move(fs));
		db = make_uniq<DuckDB>(path, &config);
	}
	~GatedDatabase() {
		FinishWriter();
	}

	//! Keeps another transaction open, or a commit syncs under the transaction lock, and arms the gate
	void HoldAndArm() {
		holder = make_uniq<Connection>(*db);
		REQUIRE_NO_FAIL(holder->Query("BEGIN"));
		REQUIRE_NO_FAIL(holder->Query("SELECT count(*) FROM t"));
		gate->Arm();
	}
	void StartWriter(const string &query) {
		HoldAndArm();
		writer = std::thread([this, query]() {
			Connection con(*db);
			writer_failed = con.Query(query)->HasError();
		});
		REQUIRE(gate->WaitUntilParked());
	}
	bool FinishWriter(bool fail_sync = false) {
		gate->Release(fail_sync);
		if (writer.joinable()) {
			writer.join();
		}
		if (holder) {
			holder->Query("ROLLBACK");
			holder.reset();
		}
		return !writer_failed;
	}

	string path;
	unique_ptr<DuckDB> db;
	GatedFsyncFileSystem *gate;
	unique_ptr<Connection> holder;
	std::thread writer;
	bool writer_failed = false;
};

idx_t ScalarValue(Connection &con, const string &query) {
	auto result = con.Query(query);
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0).GetValue<idx_t>();
}

void Setup(Connection &con) {
	// only the calling thread runs a submitted query's tasks
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con.Query("SET commit_sync_mode='background'"));
	REQUIRE_NO_FAIL(con.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(con.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
}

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

//! Submits COMMIT and runs it to the end, requiring that it never parks
void CommitWithoutParking(Connection &con) {
	auto result = con.Submit("COMMIT");
	while (true) {
		auto state = result->ExecuteTask();
		REQUIRE(state != QueryResultState::BLOCKED);
		REQUIRE(state != QueryResultState::EXECUTION_ERROR);
		if (state == QueryResultState::FINISHED) {
			return;
		}
	}
}

bool WaitForCount(Connection &con, idx_t count) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
	while (std::chrono::steady_clock::now() < deadline) {
		if (ScalarValue(con, "SELECT count(*) FROM t") == count) {
			return true;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return false;
}

} // namespace

TEST_CASE("A commit pending durability is not visible to a transaction that starts after it", "[api][group_commit]") {
	GatedDatabase gated("group_commit_bound.db");
	auto &db = *gated.db;

	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE scratch(i INTEGER)"));

	gated.StartWriter("INSERT INTO t SELECT * FROM range(" + to_string(ROW_COUNT) + ")");

	Connection reader(db);
	REQUIRE_NO_FAIL(reader.Query("BEGIN"));
	REQUIRE(ScalarValue(reader, "SELECT count(*) FROM t") == 0);

	// the rollback runs the writer's queued cleanup, which must keep the pending rows hidden
	Connection drainer(db);
	REQUIRE_NO_FAIL(drainer.Query("BEGIN"));
	REQUIRE_NO_FAIL(drainer.Query("INSERT INTO scratch VALUES (1)"));
	REQUIRE_NO_FAIL(drainer.Query("ROLLBACK"));

	REQUIRE(ScalarValue(reader, "SELECT count(*) FROM t") == 0);
	REQUIRE_NO_FAIL(reader.Query("COMMIT"));

	REQUIRE(gated.FinishWriter());

	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == ROW_COUNT);
}

TEST_CASE("A bounded transaction conflicts with the commit it cannot see", "[api][group_commit]") {
	GatedDatabase gated("group_commit_bound_conflict.db");
	auto &db = *gated.db;

	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER, v INTEGER)"));
	REQUIRE_NO_FAIL(setup.Query("INSERT INTO t VALUES (1, 0)"));

	gated.StartWriter("UPDATE t SET v = 1 WHERE i = 1");

	// cannot see the update, but must still conflict with it
	Connection writer2(db);
	REQUIRE_NO_FAIL(writer2.Query("BEGIN"));
	REQUIRE(ScalarValue(writer2, "SELECT v FROM t WHERE i = 1") == 0);
	auto conflict = writer2.Query("UPDATE t SET v = 2 WHERE i = 1");
	REQUIRE(conflict->HasError());
	REQUIRE_NO_FAIL(writer2.Query("ROLLBACK"));

	REQUIRE(gated.FinishWriter());

	REQUIRE(ScalarValue(setup, "SELECT v FROM t WHERE i = 1") == 1);
}

TEST_CASE("txid_current stays unique while commits are pending durability", "[api][group_commit]") {
	GatedDatabase gated("group_commit_bound_txid.db");
	auto &db = *gated.db;

	Connection setup(db);
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1TB'"));
	REQUIRE_NO_FAIL(setup.Query("PRAGMA disable_checkpoint_on_shutdown"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE t(i INTEGER)"));

	gated.StartWriter("INSERT INTO t SELECT * FROM range(" + to_string(ROW_COUNT) + ")");

	// same visibility bound, distinct ids
	Connection first(db);
	Connection second(db);
	REQUIRE_NO_FAIL(first.Query("BEGIN"));
	REQUIRE_NO_FAIL(second.Query("BEGIN"));
	REQUIRE(ScalarValue(first, "SELECT count(*) FROM t") == 0);
	REQUIRE(ScalarValue(second, "SELECT count(*) FROM t") == 0);
	REQUIRE(ScalarValue(first, "SELECT txid_current()") != ScalarValue(second, "SELECT txid_current()"));
	REQUIRE_NO_FAIL(first.Query("COMMIT"));
	REQUIRE_NO_FAIL(second.Query("COMMIT"));

	REQUIRE(gated.FinishWriter());
}

TEST_CASE("By default a COMMIT statement syncs on its own thread", "[api][group_commit]") {
	GatedDatabase gated("group_commit_caller_sync.db");
	Connection setup(*gated.db);
	Setup(setup);
	REQUIRE_NO_FAIL(setup.Query("RESET commit_sync_mode"));

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	// another transaction is open, so the commit does not sync under the lock
	Connection holder(*gated.db);
	REQUIRE_NO_FAIL(holder.Query("BEGIN"));
	REQUIRE_NO_FAIL(holder.Query("SELECT count(*) FROM t"));
	CommitWithoutParking(committer);
	REQUIRE_NO_FAIL(holder.Query("ROLLBACK"));
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 1);
}

TEST_CASE("By default a COMMIT statement parks behind another commit's sync and then leads", "[api][group_commit]") {
	GatedDatabase gated("group_commit_caller_follower.db");
	Connection setup(*gated.db);
	Setup(setup);
	REQUIRE_NO_FAIL(setup.Query("RESET commit_sync_mode"));

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	gated.StartWriter("INSERT INTO t SELECT * FROM range(100)");
	// the writer's fsync is in flight: the COMMIT parks instead of waiting for it on its thread
	auto commit = SubmitParkedCommit(committer);

	// the writer's sync started before this commit published, so it leads the next one when resumed
	REQUIRE(gated.FinishWriter());
	commit->Complete();
	REQUIRE_NO_FAIL(*commit);
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 101);
}

TEST_CASE("By default a checkpoint syncs for a parked COMMIT that nobody resumes", "[api][group_commit]") {
	GatedDatabase gated("group_commit_caller_checkpoint.db");
	Connection setup(*gated.db);
	Setup(setup);
	REQUIRE_NO_FAIL(setup.Query("RESET commit_sync_mode"));

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	gated.StartWriter("INSERT INTO t SELECT * FROM range(100)");
	auto commit = SubmitParkedCommit(committer);

	// the writer's sync does not cover the parked commit; with no worker threads its task is not run again
	REQUIRE(gated.FinishWriter());
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 100);
	// the checkpoint drains the WAL before replacing it: it syncs for the parked commit instead of waiting for it
	REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 101);
	commit->Complete();
	REQUIRE_NO_FAIL(*commit);
}

TEST_CASE("A COMMIT statement parks until the sync task covers it", "[api][group_commit]") {
	GatedDatabase gated("group_commit_parked.db");
	Connection setup(*gated.db);
	Setup(setup);

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	gated.HoldAndArm();
	auto commit = SubmitParkedCommit(committer);
	// the sync task runs the fsync on the async pool
	REQUIRE(gated.gate->WaitUntilParked());
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 0);

	REQUIRE(gated.FinishWriter());
	commit->Complete();
	REQUIRE_NO_FAIL(*commit);
	REQUIRE(ScalarValue(committer, "SELECT count(*) FROM t") == 1);
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 1);
}

TEST_CASE("A parked COMMIT is visible once synced, before its task resumes", "[api][group_commit]") {
	GatedDatabase gated("group_commit_parked_durable.db");
	Connection setup(*gated.db);
	Setup(setup);

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	gated.HoldAndArm();
	auto commit = SubmitParkedCommit(committer);
	REQUIRE(gated.gate->WaitUntilParked());
	REQUIRE(gated.FinishWriter());
	// nobody runs the parked task: the sync task made the commit durable, so new snapshots see it
	REQUIRE(WaitForCount(setup, 1));
	REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));
	commit->Complete();
	REQUIRE_NO_FAIL(*commit);
}

TEST_CASE("A failed WAL sync fails the parked COMMIT", "[api][group_commit]") {
	GatedDatabase gated("group_commit_parked_failure.db");
	Connection setup(*gated.db);
	Setup(setup);

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	gated.HoldAndArm();
	auto commit = SubmitParkedCommit(committer);
	REQUIRE(gated.gate->WaitUntilParked());
	gated.FinishWriter(true);
	commit->Complete();
	REQUIRE(commit->HasError());
	// the database is invalidated
	REQUIRE_FAIL(setup.Query("SELECT count(*) FROM t"));
}

TEST_CASE("A parked COMMIT blocks new transactions on its connection and completes when abandoned",
          "[api][group_commit]") {
	GatedDatabase gated("group_commit_parked_abandoned.db");
	Connection setup(*gated.db);
	Setup(setup);

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	gated.HoldAndArm();
	auto commit = SubmitParkedCommit(committer);
	REQUIRE(gated.gate->WaitUntilParked());
	// runs in a transaction without ending the open query: refused, and the COMMIT is unaffected
	REQUIRE_THROWS(committer.TableInfo("t"));
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 0);

	REQUIRE(gated.FinishWriter());
	// the client drops the result: the COMMIT is irreversible, so ending the query finishes it
	commit.reset();
	REQUIRE(ScalarValue(committer, "SELECT count(*) FROM t") == 1);
	REQUIRE(committer.TableInfo("t"));
}

TEST_CASE("A parked COMMIT resumes the commit of the remaining databases", "[api][group_commit]") {
	GatedDatabase gated("group_commit_parked_attached.db");
	Connection setup(*gated.db);
	Setup(setup);
	auto other_path = TestCreatePath("group_commit_parked_attached_other.db");
	DeleteDatabase(other_path);
	REQUIRE_NO_FAIL(setup.Query("ATTACH '" + other_path + "' AS other"));
	REQUIRE_NO_FAIL(setup.Query("CREATE TABLE other.o AS SELECT 1 AS i"));

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	// databases commit in reverse order of use: the write to t commits and parks before temp and other commit
	REQUIRE_NO_FAIL(committer.Query("CREATE TEMP TABLE tt AS SELECT 7 AS i"));
	REQUIRE(ScalarValue(committer, "SELECT count(*) FROM other.o") == 1);
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	gated.HoldAndArm();
	auto commit = SubmitParkedCommit(committer);
	REQUIRE(gated.gate->WaitUntilParked());

	REQUIRE(gated.FinishWriter());
	commit->Complete();
	REQUIRE_NO_FAIL(*commit);
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 1);
	// the temp database committed after the resume
	REQUIRE(ScalarValue(committer, "SELECT i FROM tt") == 7);
	REQUIRE(ScalarValue(committer, "SELECT count(*) FROM other.o") == 1);
}

TEST_CASE("A COMMIT that runs an automatic checkpoint does not park", "[api][group_commit]") {
	GatedDatabase gated("group_commit_checkpoint_commit.db");
	Connection setup(*gated.db);
	Setup(setup);

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t SELECT * FROM range(10000)"));
	REQUIRE_NO_FAIL(setup.Query("SET checkpoint_threshold='1KB'"));
	// another transaction is open, so the commit does not sync under the lock
	Connection holder(*gated.db);
	REQUIRE_NO_FAIL(holder.Query("BEGIN"));
	REQUIRE_NO_FAIL(holder.Query("SELECT count(*) FROM t"));
	// it syncs and checkpoints on its own thread, as the checkpoint keeps that thread busy anyway
	CommitWithoutParking(committer);
	REQUIRE_NO_FAIL(holder.Query("ROLLBACK"));
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 10000);
}

TEST_CASE("Without async threads a COMMIT statement syncs on its own thread", "[api][group_commit]") {
	GatedDatabase gated("group_commit_no_async_threads.db");
	Connection setup(*gated.db);
	Setup(setup);
	REQUIRE_NO_FAIL(setup.Query("SET async_threads=0"));

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("INSERT INTO t VALUES (1000)"));
	Connection holder(*gated.db);
	REQUIRE_NO_FAIL(holder.Query("BEGIN"));
	REQUIRE_NO_FAIL(holder.Query("SELECT count(*) FROM t"));
	CommitWithoutParking(committer);
	REQUIRE_NO_FAIL(holder.Query("ROLLBACK"));
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == 1);
}

TEST_CASE("A parked UPDATE commit holds off CHECKPOINT until it resumes", "[api][group_commit]") {
	GatedDatabase gated("group_commit_parked_update.db");
	Connection setup(*gated.db);
	Setup(setup);
	REQUIRE_NO_FAIL(setup.Query("INSERT INTO t SELECT * FROM range(1000)"));

	Connection committer(*gated.db);
	REQUIRE_NO_FAIL(committer.Query("BEGIN"));
	REQUIRE_NO_FAIL(committer.Query("UPDATE t SET i = i + 1"));
	gated.HoldAndArm();
	auto commit = SubmitParkedCommit(committer);
	REQUIRE(gated.gate->WaitUntilParked());
	// the parked transaction keeps the shared checkpoint lock it took for the update
	REQUIRE_FAIL(setup.Query("CHECKPOINT"));
	REQUIRE(ScalarValue(setup, "SELECT sum(i) FROM t") == 499500);

	REQUIRE(gated.FinishWriter());
	commit->Complete();
	REQUIRE_NO_FAIL(*commit);
	REQUIRE(ScalarValue(setup, "SELECT sum(i) FROM t") == 500500);
	REQUIRE_NO_FAIL(setup.Query("CHECKPOINT"));
}

TEST_CASE("COMMIT statements alongside checkpoints, worker threads and abandoned results", "[api][group_commit]") {
	constexpr idx_t COMMITTERS = 4;
	constexpr idx_t COMMITS = 60;
	GatedDatabase gated("group_commit_parked_concurrent.db");
	Connection setup(*gated.db);
	Setup(setup);
	REQUIRE_NO_FAIL(setup.Query("SET threads=4"));
	std::atomic<bool> stop {false};
	mutex error_lock;
	vector<string> errors;
	std::thread checkpointer([&]() {
		Connection con(*gated.db);
		while (!stop) {
			auto result = con.Query("CHECKPOINT");
			if (result->HasError()) {
				lock_guard<mutex> guard(error_lock);
				errors.push_back("CHECKPOINT: " + result->GetError());
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
		}
	});
	vector<std::thread> committers;
	for (idx_t c = 0; c < COMMITTERS; c++) {
		committers.emplace_back([&, c]() {
			Connection con(*gated.db);
			auto run = [&](const string &query) {
				auto result = con.Query(query);
				if (result->HasError()) {
					lock_guard<mutex> guard(error_lock);
					errors.push_back(query + ": " + result->GetError());
					return false;
				}
				return true;
			};
			for (idx_t i = 0; i < COMMITS; i++) {
				auto value = to_string(c * COMMITS + i);
				if (!run("BEGIN") || !run("INSERT INTO t VALUES (" + value + ")")) {
					return;
				}
				if (i % 2 == 0) {
					if (!run("COMMIT")) {
						return;
					}
				} else {
					// dropped at once or after a task, while workers may run it and the sync task may wake it
					auto commit = con.Submit("COMMIT");
					if (i % 4 == 3) {
						commit->ExecuteTask();
					}
					commit.reset();
					if (!con.context->transaction.IsAutoCommit() && !run("COMMIT")) {
						// dropped before any task ran it: aborted, so the transaction is still open
						return;
					}
				}
				// read-your-writes: the next transaction sees the commit
				auto count = con.Query("SELECT count(*) FROM t WHERE i = " + value);
				if (count->HasError() || count->Collection().GetValue(0, 0).GetValue<idx_t>() != 1) {
					lock_guard<mutex> guard(error_lock);
					errors.push_back("commit " + value + " not visible to its connection");
				}
			}
		});
	}
	for (auto &committer : committers) {
		committer.join();
	}
	stop = true;
	checkpointer.join();
	INFO(StringUtil::Join(errors, "\n"));
	REQUIRE(errors.empty());
	REQUIRE(ScalarValue(setup, "SELECT count(*) FROM t") == COMMITTERS * COMMITS);
}
