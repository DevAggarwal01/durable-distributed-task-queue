#include "ddtq/store.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <future>
#include <pqxx/pqxx>
#include <set>
#include <thread>

TEST(Common, UuidAndFingerprint) {
  const auto a = ddtq::uuid(), b = ddtq::uuid();
  EXPECT_TRUE(ddtq::valid_uuid(a));
  EXPECT_NE(a, b);
  EXPECT_FALSE(ddtq::valid_uuid("bad"));
  EXPECT_EQ(ddtq::fingerprint("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}
class Store : public testing::Test {
 protected:
  std::string url, queue;
  std::unique_ptr<ddtq::Store> store;
  void SetUp() override {
    auto* value = std::getenv("DDTQ_TEST_DATABASE_URL");
    if (!value) GTEST_SKIP() << "DDTQ_TEST_DATABASE_URL is required for PostgreSQL tests";
    url = value;
    queue = "test-" + ddtq::uuid();
    store = std::make_unique<ddtq::Store>(url, ddtq::Config{30, 7200, 4});
  }
  ddtq::Job enqueue(const std::string& key = "key") {
    return store->enqueue(queue, key, "payload");
  }
  ddtq::Attempt claim() {
    auto rows = store->claim(queue, "worker", 1);
    if (rows.size() != 1) throw std::runtime_error("expected one claim");
    return rows[0];
  }
  void sql(const std::string& statement, const std::string& id) {
    pqxx::connection c(url);
    pqxx::work tx(c);
    tx.exec_params(statement, id);
    tx.commit();
  }
  void expire(const std::string& id) {
    sql("UPDATE attempts SET lease_deadline=clock_timestamp()-interval '1 second' WHERE "
        "attempt_id=$1",
        id);
  }
  void eligible(const std::string& id) {
    sql("UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '1 second' WHERE job_id=$1",
        id);
  }
  std::string sibling(const ddtq::Attempt& a) {
    auto id = ddtq::uuid();
    pqxx::connection c(url);
    pqxx::work tx(c);
    tx.exec_params(
        "INSERT INTO attempts(attempt_id,job_id,round,kind,worker_id,lease_deadline,hard_deadline) "
        "VALUES($1,$2,$3,'speculative','sibling',clock_timestamp()+interval '30 seconds',"
        "clock_timestamp()+interval '1 hour')",
        id, a.job_id, a.round);
    tx.commit();
    return id;
  }
};
TEST_F(Store, IdempotentEnqueueAndConflict) {
  auto job = enqueue();
  EXPECT_EQ(enqueue().id, job.id);
  EXPECT_THROW(store->enqueue(queue, "key", "different"), ddtq::Error);
}
TEST_F(Store, EnqueueRace) {
  std::vector<std::future<std::string>> futures;
  for (int i = 0; i < 12; ++i)
    futures.push_back(std::async(std::launch::async, [&] { return enqueue().id; }));
  std::set<std::string> ids;
  for (auto& f : futures) ids.insert(f.get());
  EXPECT_EQ(ids.size(), 1);
}
TEST_F(Store, ConcurrentClaimsAcrossTwoStores) {
  for (int i = 0; i < 24; ++i) enqueue(std::to_string(i));
  ddtq::Store other(url, {30, 7200, 4});
  std::vector<std::future<std::vector<ddtq::Attempt>>> futures;
  for (int i = 0; i < 12; ++i)
    futures.push_back(std::async(std::launch::async, [&, i] {
      return (i % 2 ? other : *store).claim(queue, std::to_string(i), 2);
    }));
  std::set<std::string> jobs;
  for (auto& f : futures)
    for (auto& a : f.get()) EXPECT_TRUE(jobs.insert(a.job_id).second);
  EXPECT_EQ(jobs.size(), 24);
}
TEST_F(Store, CompletionReplayAndReopen) {
  auto job = enqueue();
  auto a = claim();
  store->complete(a.id, "result");
  EXPECT_NO_THROW(store->complete(a.id, "result"));
  EXPECT_THROW(store->complete(a.id, "changed"), ddtq::Error);
  EXPECT_THROW(store->heartbeat(a.id, 2), ddtq::Error);
  store.reset();
  store = std::make_unique<ddtq::Store>(url, ddtq::Config{30, 7200, 2});
  auto saved = store->get(job.id);
  EXPECT_EQ(saved.state, "succeeded");
  EXPECT_EQ(saved.result, "result");
  EXPECT_EQ(saved.winner, a.id);
}
TEST_F(Store, ExpiredAttemptCannotPublishBeforeReaping) {
  auto job = enqueue();
  auto a = claim();
  expire(a.id);
  EXPECT_THROW(store->complete(a.id, "stale"), ddtq::Error);
  EXPECT_THROW(store->heartbeat(a.id, 2), ddtq::Error);
  EXPECT_THROW(store->fail(a.id, "stale"), ddtq::Error);
  store->reap();
  auto ready = store->get(job.id);
  EXPECT_EQ(ready.state, "ready");
  EXPECT_EQ(ready.round, 2);
  EXPECT_TRUE(store->claim(queue, "worker", 1).empty());
  eligible(job.id);
  auto next = claim();
  EXPECT_EQ(next.round, 2);
  EXPECT_NE(next.id, a.id);
  EXPECT_THROW(store->complete(a.id, "stale"), ddtq::Error);
  store->complete(next.id, "winner");
}
TEST_F(Store, FailReplayDoesNotAdvanceRoundTwice) {
  auto job = enqueue();
  auto a = claim();
  store->fail(a.id, "temporary");
  EXPECT_NO_THROW(store->fail(a.id, "temporary"));
  EXPECT_EQ(store->get(job.id).round, 2);
  EXPECT_THROW(store->fail(a.id, "changed"), ddtq::Error);
}
TEST_F(Store, PermanentFailureIsTerminal) {
  auto job = enqueue();
  auto a = claim();
  store->fail(a.id, "invalid input", true);
  EXPECT_EQ(store->get(job.id).state, "dead");
  EXPECT_TRUE(store->claim(queue, "worker", 1).empty());
  EXPECT_NO_THROW(store->fail(a.id, "invalid input", true));
}
TEST_F(Store, FiveRoundsThenDead) {
  auto job = enqueue();
  for (int round = 1; round <= 5; ++round) {
    auto a = claim();
    EXPECT_EQ(a.round, round);
    store->fail(a.id, "failure");
    if (round < 5) eligible(job.id);
  }
  EXPECT_EQ(store->get(job.id).state, "dead");
  EXPECT_EQ(store->get(job.id).round, 5);
}
TEST_F(Store, HeartbeatIsMonotonicAndHardBounded) {
  enqueue();
  auto a = claim();
  store->heartbeat(a.id, 12);
  store->heartbeat(a.id, 3);
  pqxx::connection c(url);
  pqxx::read_transaction tx(c);
  auto r = tx.exec_params1(
      "SELECT progress,lease_deadline<=hard_deadline AS bounded FROM attempts WHERE attempt_id=$1",
      a.id);
  EXPECT_EQ(r[0].as<int>(), 12);
  EXPECT_TRUE(r[1].as<bool>());
}
TEST_F(Store, ReaperDoesNotExpireRenewedLease) {
  auto job = enqueue();
  auto a = claim();
  store->heartbeat(a.id, 1);
  store->reap();
  EXPECT_EQ(store->get(job.id).state, "running");
  EXPECT_NO_THROW(store->complete(a.id, "result"));
}
TEST_F(Store, ReapersAdvanceOnlyOneRound) {
  auto job = enqueue();
  auto a = claim();
  expire(a.id);
  ddtq::Store other(url, {30, 7200, 2});
  auto future = std::async(std::launch::async, [&] { other.reap(); });
  store->reap();
  future.get();
  EXPECT_EQ(store->get(job.id).round, 2);
  EXPECT_EQ(store->get(job.id).state, "ready");
}
TEST_F(Store, HeartbeatAndReaperCannotReviveExpiredLease) {
  auto job = enqueue();
  auto a = claim();
  expire(a.id);
  auto future =
      std::async(std::launch::async, [&] { EXPECT_THROW(store->heartbeat(a.id, 1), ddtq::Error); });
  store->reap();
  future.get();
  EXPECT_EQ(store->get(job.id).state, "ready");
  EXPECT_EQ(store->get(job.id).round, 2);
}
TEST_F(Store, CompletionRechecksTimeAfterWaitingForLock) {
  enqueue();
  auto a = claim();
  pqxx::connection c(url);
  pqxx::work lock(c);
  lock.exec_params("SELECT 1 FROM jobs WHERE job_id=$1 FOR UPDATE", a.job_id);
  lock.exec_params(
      "UPDATE attempts SET lease_deadline=clock_timestamp()+interval '100 milliseconds' WHERE "
      "attempt_id=$1",
      a.id);
  auto future = std::async(std::launch::async,
                           [&] { EXPECT_THROW(store->complete(a.id, "late"), ddtq::Error); });
  EXPECT_EQ(future.wait_for(std::chrono::milliseconds(250)), std::future_status::timeout);
  lock.commit();
  future.get();
}
TEST_F(Store, FailureDoesNotKillHealthySibling) {
  auto job = enqueue();
  auto a = claim();
  auto copy = sibling(a);
  store->fail(a.id, "failure");
  EXPECT_EQ(store->get(job.id).state, "running");
  EXPECT_EQ(store->get(job.id).round, 1);
  store->complete(copy, "result");
  EXPECT_EQ(store->get(job.id).winner, copy);
}
TEST_F(Store, TwoAttemptsHaveOneWinner) {
  auto job = enqueue();
  auto a = claim();
  auto copy = sibling(a);
  std::promise<void> gate;
  auto start = gate.get_future().share();
  std::atomic<int> winners = 0;
  auto finish = [&](const std::string& id) {
    start.wait();
    try {
      store->complete(id, id);
      ++winners;
    } catch (const ddtq::Error& e) {
      EXPECT_EQ(e.code, ddtq::ErrorCode::stale);
    }
  };
  auto future = std::async(std::launch::async, finish, a.id);
  gate.set_value();
  finish(copy);
  future.get();
  EXPECT_EQ(winners, 1);
  auto saved = store->get(job.id);
  EXPECT_EQ(saved.result, saved.winner);
}
TEST_F(Store, ExpiredSiblingDoesNotKeepRoundAlive) {
  auto job = enqueue();
  auto a = claim();
  auto copy = sibling(a);
  expire(copy);
  store->fail(a.id, "failure");
  EXPECT_EQ(store->get(job.id).state, "ready");
  EXPECT_EQ(store->get(job.id).round, 2);
}
TEST_F(Store, InvalidArgumentsAreRejected) {
  EXPECT_THROW(store->get("bad"), ddtq::Error);
  EXPECT_THROW(store->claim(queue, "worker", 9), ddtq::Error);
  EXPECT_THROW(store->enqueue(queue, "", "payload"), ddtq::Error);
  EXPECT_THROW(store->heartbeat(ddtq::uuid(), -1), ddtq::Error);
}
TEST_F(Store, CheckpointReplayAndMonotonicPrefix) {
  auto job = store->enqueue(queue, "key", "payload", {"legacy", 12});
  auto a = claim();
  auto request = ddtq::uuid();
  store->checkpoint(a.id, request, "manifest-six", 6);
  EXPECT_NO_THROW(store->checkpoint(a.id, request, "manifest-six", 6));
  EXPECT_THROW(store->checkpoint(a.id, request, "different", 6), ddtq::Error);
  store->checkpoint(a.id, ddtq::uuid(), "manifest-four", 4);
  EXPECT_EQ(store->get(job.id).checkpoint_prefix, 6);
  store->fail(a.id, "retry");
  eligible(job.id);
  auto resumed = claim();
  EXPECT_EQ(resumed.starting_prefix, 6);
  EXPECT_EQ(resumed.checkpoint, "manifest-six");
  EXPECT_THROW(store->checkpoint(a.id, ddtq::uuid(), "stale", 8), ddtq::Error);
  EXPECT_NO_THROW(store->checkpoint(a.id, request, "manifest-six", 6));
  store->complete(resumed.id, "result");
}
TEST_F(Store, ConcurrentCheckpointsKeepLongestPrefix) {
  auto job = store->enqueue(queue, "key", "payload", {"legacy", 12});
  auto a = claim();
  auto future =
      std::async(std::launch::async, [&] { store->checkpoint(a.id, ddtq::uuid(), "four", 4); });
  store->checkpoint(a.id, ddtq::uuid(), "eight", 8);
  future.get();
  EXPECT_EQ(store->get(job.id).checkpoint_prefix, 8);
  store->complete(a.id, "result");
}
TEST_F(Store, SpeculationUsesDifferentWorkerAndGlobalSlot) {
  auto job = store->enqueue(queue, "key", "payload", {"legacy", 12});
  auto a = claim();
  store->checkpoint(a.id, ddtq::uuid(), "four", 4);
  ddtq::Config config;
  config.policy = "fixed";
  config.minimum_runtime = 0;
  config.stall_seconds = 0;
  config.speculation_cap = 1;
  ddtq::Store scheduler(url, config);
  EXPECT_TRUE(scheduler.claim(queue, "worker", 1).empty());
  auto copy = scheduler.claim(queue, "other", 1);
  ASSERT_EQ(copy.size(), 1);
  EXPECT_EQ(copy[0].kind, "speculative");
  EXPECT_EQ(copy[0].starting_prefix, 4);
  EXPECT_TRUE(scheduler.claim(queue, "third", 1).empty());
  scheduler.complete(copy[0].id, "winner");
  pqxx::connection c(url);
  pqxx::read_transaction tx(c);
  EXPECT_EQ(
      tx.exec1("SELECT count(*) FROM speculation_slots WHERE attempt_id IS NOT NULL")[0].as<int>(),
      0);
  EXPECT_EQ(store->get(job.id).winner, copy[0].id);
}
TEST_F(Store, GlobalCapAcrossConcurrentSchedulers) {
  std::vector<ddtq::Attempt> primaries;
  for (int i = 0; i < 4; ++i) {
    store->enqueue(queue, std::to_string(i), "payload", {"legacy", 12});
    primaries.push_back(claim());
  }
  ddtq::Config config;
  config.policy = "fixed";
  config.minimum_runtime = 0;
  config.stall_seconds = 0;
  config.speculation_cap = 2;
  ddtq::Store first(url, config), second(url, config);
  std::vector<std::future<std::vector<ddtq::Attempt>>> futures;
  for (int i = 0; i < 8; ++i)
    futures.push_back(std::async(std::launch::async, [&, i] {
      return (i % 2 ? first : second).claim(queue, "copy-" + std::to_string(i), 1);
    }));
  std::vector<ddtq::Attempt> copies;
  for (auto& future : futures)
    for (auto& a : future.get()) copies.push_back(a);
  EXPECT_LE(copies.size(), 2);
  // Concurrent SKIP LOCKED scans may see no candidate; a subsequent pull fills free capacity.
  for (int i = 0; i < 4 && copies.size() < 2; ++i)
    for (auto& a : first.claim(queue, "later-" + std::to_string(i), 1)) copies.push_back(a);
  EXPECT_EQ(copies.size(), 2);
  EXPECT_TRUE(second.claim(queue, "over-cap", 1).empty());
  for (const auto& a : copies) store->complete(a.id, "result");
  for (const auto& a : primaries) {
    try {
      store->complete(a.id, "result");
    } catch (const ddtq::Error&) {
    }
  }
}
TEST_F(Store, FreshJobsTakePriorityOverSpeculation) {
  store->enqueue(queue, "slow", "payload", {"legacy", 12});
  auto a = claim();
  auto fresh = store->enqueue(queue, "fresh", "payload", {"legacy", 12});
  ddtq::Config config;
  config.policy = "fixed";
  config.minimum_runtime = 0;
  config.stall_seconds = 0;
  ddtq::Store scheduler(url, config);
  auto next = scheduler.claim(queue, "other", 1);
  ASSERT_EQ(next.size(), 1);
  EXPECT_EQ(next[0].job_id, fresh.id);
  EXPECT_EQ(next[0].kind, "primary");
  store->complete(a.id, "done");
  store->complete(next[0].id, "done");
}
TEST_F(Store, ReaperReturnsExpiredSpeculationSlot) {
  auto job = store->enqueue(queue, "key", "payload", {"legacy", 12});
  auto primary = claim();
  ddtq::Config config;
  config.policy = "fixed";
  config.minimum_runtime = 0;
  config.stall_seconds = 0;
  ddtq::Store scheduler(url, config);
  auto copies = scheduler.claim(queue, "copy", 1);
  ASSERT_EQ(copies.size(), 1);
  expire(copies[0].id);
  scheduler.reap();
  EXPECT_EQ(store->get(job.id).state, "running");
  EXPECT_TRUE(scheduler.claim(queue, "another", 1).empty());
  pqxx::connection c(url);
  pqxx::read_transaction tx(c);
  EXPECT_EQ(
      tx.exec1("SELECT count(*) FROM speculation_slots WHERE attempt_id IS NOT NULL")[0].as<int>(),
      0);
  store->complete(primary.id, "result");
}
TEST_F(Store, PrefersAWorkerOnADifferentHost) {
  auto same = store->enqueue(queue, "same", "payload", {"legacy", 12});
  auto first = store->claim(queue, "first", 1, "host-a");
  auto different = store->enqueue(queue, "different", "payload", {"legacy", 12});
  store->claim(queue, "second", 1, "host-b");
  ddtq::Config config;
  config.policy = "fixed";
  config.minimum_runtime = 0;
  config.stall_seconds = 0;
  ddtq::Store scheduler(url, config);
  auto copy = scheduler.claim(queue, "replacement", 1, "host-a");
  ASSERT_EQ(copy.size(), 1);
  EXPECT_EQ(copy[0].job_id, different.id);
  scheduler.complete(copy[0].id, "result");
  store->complete(first[0].id, "result");
  EXPECT_EQ(store->get(same.id).state, "succeeded");
}
TEST_F(Store, RuntimeLimitIsPinnedAtEnqueue) {
  ddtq::Config config;
  config.runtime_seconds = 3;
  ddtq::Store short_runtime(url, config);
  auto job = short_runtime.enqueue(queue, "pinned-runtime", "payload");
  auto a = claim();
  pqxx::connection c(url);
  pqxx::read_transaction tx(c);
  EXPECT_LT(
      tx.exec_params1(
            "SELECT extract(epoch FROM hard_deadline-created_at) FROM attempts WHERE attempt_id=$1",
            a.id)[0]
          .as<double>(),
      4);
  store->complete(a.id, "done");
  EXPECT_EQ(store->get(job.id).state, "succeeded");
}
int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  if (testing::GTEST_FLAG(filter).find("Store.") != std::string::npos &&
      !std::getenv("DDTQ_TEST_DATABASE_URL"))
    return 77;
  return RUN_ALL_TESTS();
}
