#include "ddtq/store.hpp"

#include <algorithm>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <mutex>
#include <optional>
#include <pqxx/pqxx>
#include <sstream>

namespace ddtq {
struct Store::Impl {
  struct Connection {
    Impl& owner;
    std::unique_ptr<pqxx::connection> value;
    explicit Connection(Impl& owner);
    ~Connection();
  };
  Config config_;
  std::string url_;
  std::mutex mutex_;
  std::condition_variable available_;
  std::vector<std::unique_ptr<pqxx::connection>> pool_;
  explicit Impl(std::string url, Config config);
  Job enqueue(const std::string&, const std::string&, const std::string&, EnqueueMetadata);
  Job get(const std::string&);
  std::vector<Attempt> claim(const std::string&, const std::string&, int, const std::string&);
  Attempt attempt(const std::string&);
  void checkpoint(const std::string&, const std::string&, const std::string&, int);
  ArtifactRoots artifact_roots(int);
  std::string metrics();
  void release_slots(pqxx::work&);
  int64_t heartbeat(const std::string&, int64_t);
  std::string lock_attempt(pqxx::work&, const std::string&);
  void reconcile(pqxx::work&, const std::string&);
  void finish(const std::string&, const std::string&, const std::string&, bool);
  int reap(int);
};
namespace {
void require_id(const std::string& id) {
  if (!valid_uuid(id)) throw Error(ErrorCode::invalid, "invalid UUID");
}
void require_text(const std::string& text, size_t max, const std::string& field) {
  if (text.empty() || text.size() > max || text.find('\0') != std::string::npos)
    throw Error(ErrorCode::invalid, "invalid " + field);
}
Job read_job(const pqxx::row& r) {
  return {r["job_id"].as<std::string>(),
          r["state"].as<std::string>(),
          r["payload"].as<std::string>(),
          r["result"].as<std::string>(""),
          r["winning_attempt_id"].as<std::string>(""),
          r["last_error"].as<std::string>(),
          r["round"].as<int>(),
          r["checkpoint_ref"].as<std::string>(),
          r["checkpoint_prefix"].as<int>(),
          r["job_type"].as<std::string>(),
          r["total_segments"].as<int>()};
}
}  // namespace
Store::Impl::Impl(std::string url, Config config) : config_(config), url_(std::move(url)) {
  if (config.pool_size < 1 || config.pool_size > 64 || config.lease_seconds < 1 ||
      config.runtime_seconds < 1)
    throw Error(ErrorCode::invalid, "invalid store configuration");
  for (int i = 0; i < config.pool_size; ++i)
    pool_.push_back(std::make_unique<pqxx::connection>(url_));
}
Store::Impl::Connection::Connection(Impl& store) : owner(store) {
  std::unique_lock lock(owner.mutex_);
  owner.available_.wait(lock, [&] { return !owner.pool_.empty(); });
  value = std::move(owner.pool_.back());
  owner.pool_.pop_back();
  lock.unlock();
  try {
    if (!value->is_open()) value = std::make_unique<pqxx::connection>(owner.url_);
  } catch (...) {
    lock.lock();
    owner.pool_.push_back(std::move(value));
    lock.unlock();
    owner.available_.notify_one();
    throw;
  }
}
Store::Impl::Connection::~Connection() {
  {
    std::lock_guard lock(owner.mutex_);
    owner.pool_.push_back(std::move(value));
  }
  owner.available_.notify_one();
}
Job Store::Impl::enqueue(const std::string& queue, const std::string& key,
                         const std::string& payload, EnqueueMetadata metadata) {
  require_text(queue, 128, "queue");
  require_text(key, 256, "idempotency key");
  require_text(payload, 1024 * 1024, "payload");
  Connection c(*this);
  pqxx::work tx(*c.value);
  const auto digest = fingerprint(payload);
  tx.exec_params(
      "INSERT INTO "
      "jobs(job_id,queue_name,idempotency_key,request_fingerprint,payload,job_type,total_segments,"
      "runtime_seconds) "
      "VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(queue_name,idempotency_key) DO NOTHING",
      uuid(), queue, key, digest, payload, metadata.handler, metadata.segments,
      metadata.handler == "ffmpeg" && config_.video_runtime_seconds > 0
          ? config_.video_runtime_seconds
          : config_.runtime_seconds);
  const auto row =
      tx.exec_params1("SELECT * FROM jobs WHERE queue_name=$1 AND idempotency_key=$2", queue, key);
  if (row["request_fingerprint"].as<std::string>() != digest)
    throw Error(ErrorCode::conflict, "idempotency key was already used for another payload");
  auto job = read_job(row);
  tx.commit();
  log("enqueue", job.id);
  return job;
}
Job Store::Impl::get(const std::string& id) {
  require_id(id);
  Connection c(*this);
  pqxx::read_transaction tx(*c.value);
  auto rows = tx.exec_params("SELECT * FROM jobs WHERE job_id=$1", id);
  if (rows.empty()) throw Error(ErrorCode::missing, "job not found");
  return read_job(rows[0]);
}
std::vector<Attempt> Store::Impl::claim(const std::string& queue, const std::string& worker,
                                        int capacity, const std::string& host) {
  require_text(queue, 128, "queue");
  require_text(worker, 256, "worker");
  if (capacity < 1 || capacity > 8)
    throw Error(ErrorCode::invalid, "capacity must be between 1 and 8");
  Connection c(*this);
  pqxx::work tx(*c.value);
  auto rows = tx.exec_params(
      "SELECT * FROM jobs WHERE queue_name=$1 AND state='ready' "
      "AND next_eligible_at<=clock_timestamp() ORDER BY next_eligible_at,job_id "
      "LIMIT $2 FOR UPDATE SKIP LOCKED",
      queue, capacity);
  std::vector<Attempt> attempts;
  auto create = [&](const pqxx::row& row, const std::string& kind, int slot) {
    auto id = uuid();
    auto job = row["job_id"].as<std::string>();
    auto deadline =
        tx.exec_params1(
              "WITH t AS (SELECT clock_timestamp() n) INSERT INTO attempts "
              "(attempt_id,job_id,round,kind,worker_id,host_id,starting_checkpoint,starting_prefix,"
              "progress,lease_deadline,hard_deadline) "
              "SELECT "
              "$1,$2,$3,$4,$5,$6,$7,$8::int,$8::int,n+make_interval(secs=>LEAST($9::int,$10::int)),"
              "n+make_"
              "interval(secs=>$10::int) FROM t "
              "RETURNING (extract(epoch FROM lease_deadline)*1000)::bigint",
              id, job, row["round"].as<int>(), kind, worker, host,
              row["checkpoint_ref"].as<std::string>(), row["checkpoint_prefix"].as<int>(),
              config_.lease_seconds, row["runtime_seconds"].as<int>())[0]
            .as<int64_t>();
    if (slot)
      tx.exec_params("UPDATE speculation_slots SET attempt_id=$2 WHERE slot_id=$1", slot, id);
    tx.exec_params("UPDATE jobs SET state='running',updated_at=clock_timestamp() WHERE job_id=$1",
                   job);
    attempts.push_back({id, job, row["payload"].as<std::string>(), row["round"].as<int>(), deadline,
                        row["checkpoint_ref"].as<std::string>(), row["checkpoint_prefix"].as<int>(),
                        kind});
  };
  for (const auto& row : rows) {
    create(row, "primary", 0);
  }
  if (rows.empty() && config_.policy != "off") {
    auto candidates = tx.exec_params(
        "SELECT j.*,EXISTS(SELECT 1 FROM attempts a WHERE a.job_id=j.job_id AND a.status='active' "
        "AND a.host_id=$2) same_host FROM jobs j WHERE queue_name=$1 AND state='running' AND "
        "total_segments-checkpoint_prefix>=4 "
        "ORDER BY job_id LIMIT 32 FOR UPDATE SKIP LOCKED",
        queue, host);
    std::vector<pqxx::row> ordered(candidates.begin(), candidates.end());
    std::stable_sort(ordered.begin(), ordered.end(), [](const auto& a, const auto& b) {
      return a["same_host"].template as<bool>() < b["same_host"].template as<bool>();
    });
    for (const auto& row : ordered) {
      const auto job = row["job_id"].as<std::string>();
      auto active = tx.exec_params(
          "SELECT *,extract(epoch FROM clock_timestamp()-created_at) age,"
          "extract(epoch FROM clock_timestamp()-progress_at) stalled FROM attempts WHERE job_id=$1 "
          "ORDER BY attempt_id FOR UPDATE",
          job);
      bool already = false;
      std::optional<pqxx::row> primary;
      for (const auto& a : active) {
        if (a["round"].as<int>() != row["round"].as<int>()) continue;
        if (a["kind"].as<std::string>() == "speculative")
          already = true;
        else
          primary = a;
      }
      if (already || !primary) continue;
      const auto& p = *primary;
      if (p["status"].as<std::string>() != "active" || p["worker_id"].as<std::string>() == worker ||
          p["age"].as<double>() < config_.minimum_runtime)
        continue;
      if (tx.exec_params(
                "SELECT 1 FROM attempts WHERE attempt_id=$1 AND lease_deadline>clock_timestamp()",
                p["attempt_id"].as<std::string>())
              .empty())
        continue;
      bool launch = p["stalled"].as<double>() >= config_.stall_seconds;
      if (config_.policy == "adaptive") {
        const int bucket = row["total_segments"].as<int>() / 10;
        auto samples = tx.exec_params1(
            "SELECT count(*),avg(seconds_per_segment) FROM (SELECT seconds_per_segment FROM "
            "duration_samples "
            "WHERE job_type=$1 AND size_bucket=$2 ORDER BY recorded_at DESC LIMIT 1000) s",
            row["job_type"].as<std::string>(), bucket);
        const double rate = p["segment_seconds"].as<double>();
        if (samples[0].as<int>() >= config_.minimum_samples && rate > 0) {
          double remaining = std::max(0, row["total_segments"].as<int>() - p["progress"].as<int>());
          double original = std::max(rate, p["stalled"].as<double>()) * remaining;
          double replacement = samples[1].as<double>() * (row["total_segments"].as<int>() -
                                                          row["checkpoint_prefix"].as<int>()) +
                               config_.replacement_overhead;
          launch = remaining > 0 && replacement <= 0.75 * original;
          log("speculation_estimate", job + " original=" + std::to_string(original) +
                                          " replacement=" + std::to_string(replacement));
        }
      }
      if (!launch) continue;
      auto slots = tx.exec_params(
          "SELECT slot_id FROM speculation_slots WHERE attempt_id IS NULL AND slot_id<=$1 ORDER BY "
          "slot_id LIMIT 1 FOR UPDATE SKIP LOCKED",
          config_.speculation_cap);
      if (slots.empty()) break;
      create(row, "speculative", slots[0][0].as<int>());
      break;  // bounded one speculative dispatch per pull
    }
  }
  tx.commit();
  for (const auto& a : attempts)
    log("claim", a.job_id + " attempt=" + a.id + " round=" + std::to_string(a.round));
  return attempts;
}
std::string Store::Impl::lock_attempt(pqxx::work& tx, const std::string& id) {
  require_id(id);
  auto rows = tx.exec_params("SELECT job_id FROM attempts WHERE attempt_id=$1", id);
  if (rows.empty()) throw Error(ErrorCode::missing, "attempt not found");
  auto job = rows[0][0].as<std::string>();
  tx.exec_params("SELECT job_id FROM jobs WHERE job_id=$1 FOR UPDATE", job);
  tx.exec_params("SELECT attempt_id FROM attempts WHERE job_id=$1 ORDER BY attempt_id FOR UPDATE",
                 job);
  return job;
}
int64_t Store::Impl::heartbeat(const std::string& id, int64_t progress) {
  if (progress < 0) throw Error(ErrorCode::invalid, "negative progress");
  Connection c(*this);
  pqxx::work tx(*c.value);
  auto job = lock_attempt(tx, id);
  auto rows = tx.exec_params(
      "WITH t AS (SELECT clock_timestamp() AS n) "
      "UPDATE attempts a SET "
      "lease_deadline=LEAST(t.n+make_interval(secs=>$3::int),a.hard_deadline),"
      "segment_seconds=CASE WHEN $2::bigint>a.progress THEN CASE WHEN a.segment_seconds=0 THEN "
      "extract(epoch FROM t.n-a.progress_at)/($2::bigint-a.progress) ELSE 0.3*extract(epoch FROM "
      "t.n-a.progress_at)/($2::bigint-a.progress)+0.7*a.segment_seconds END ELSE a.segment_seconds "
      "END,"
      "progress_at=CASE WHEN $2::bigint>a.progress THEN t.n ELSE a.progress_at END,"
      "progress=GREATEST(a.progress,$2) FROM t,jobs j WHERE a.attempt_id=$1 AND j.job_id=a.job_id "
      "AND j.state='running' AND a.status='active' AND a.lease_deadline>t.n "
      "RETURNING (extract(epoch FROM a.lease_deadline)*1000)::bigint",
      id, progress, config_.lease_seconds);
  if (rows.empty()) throw Error(ErrorCode::stale, "attempt expired or superseded; stop execution");
  auto deadline = rows[0][0].as<int64_t>();
  tx.commit();
  return deadline;
}
void Store::Impl::reconcile(pqxx::work& tx, const std::string& job) {
  // The caller already holds the job and attempt locks. Expired siblings cannot keep a round alive.
  tx.exec_params(
      "UPDATE attempts SET status='expired',ended_at=clock_timestamp() WHERE job_id=$1 AND "
      "status='active' "
      "AND lease_deadline<=clock_timestamp()",
      job);
  auto state = tx.exec_params1("SELECT state,round FROM jobs WHERE job_id=$1", job);
  if (state["state"].as<std::string>() != "running") return;
  if (!tx.exec_params("SELECT 1 FROM attempts WHERE job_id=$1 AND status='active'", job).empty())
    return;
  const int round = state["round"].as<int>();
  if (round >= 5) {
    tx.exec_params(
        "UPDATE jobs SET state='dead',updated_at=clock_timestamp(),"
        "last_error=CASE WHEN last_error='' THEN 'retry budget exhausted' ELSE last_error END "
        "WHERE job_id=$1",
        job);
  } else {
    tx.exec_params(
        "UPDATE jobs SET state='ready',round=round+1,updated_at=clock_timestamp(),"
        "next_eligible_at=clock_timestamp()+make_interval(secs=>$2::int*(0.5+random())) WHERE "
        "job_id=$1",
        job, 1 << (round - 1));
  }
}
void Store::Impl::finish(const std::string& id, const std::string& operation,
                         const std::string& body, bool permanent) {
  if (body.size() > 1024 * 1024 || body.find('\0') != std::string::npos)
    throw Error(ErrorCode::invalid, "invalid result/error payload");
  Connection c(*this);
  pqxx::work tx(*c.value);
  auto job = lock_attempt(tx, id);
  auto row = tx.exec_params1(
      "SELECT a.*,j.state AS job_state,a.lease_deadline>clock_timestamp() AS live "
      "FROM attempts a JOIN jobs j USING(job_id) WHERE attempt_id=$1",
      id);
  const auto digest = fingerprint(std::string(permanent ? "1:" : "0:") + body);
  if (!row["terminal_operation"].is_null()) {
    if (row["terminal_operation"].as<std::string>() == operation &&
        row["terminal_fingerprint"].as<std::string>() == digest) {
      tx.commit();
      return;
    }
    throw Error(ErrorCode::conflict, "terminal operation conflicts with recorded outcome");
  }
  if (row["status"].as<std::string>() != "active" ||
      row["job_state"].as<std::string>() != "running" || !row["live"].as<bool>())
    throw Error(ErrorCode::stale, "attempt expired or superseded; stop execution");
  tx.exec_params(
      "UPDATE attempts SET "
      "status=$2,terminal_operation=$3,terminal_fingerprint=$4,ended_at=clock_timestamp() WHERE "
      "attempt_id=$1",
      id, operation == "complete" ? "succeeded" : "failed", operation, digest);
  if (operation == "complete") {
    tx.exec_params(
        "UPDATE attempts SET progress=GREATEST(progress,(SELECT total_segments FROM jobs WHERE "
        "job_id=$2)) WHERE attempt_id=$1",
        id, job);
    tx.exec_params(
        "UPDATE jobs SET state='succeeded',winning_attempt_id=$2,result=$3,last_error='',"
        "updated_at=clock_timestamp() WHERE job_id=$1",
        job, id, body);
    tx.exec_params(
        "UPDATE attempts SET status='superseded',ended_at=clock_timestamp() WHERE job_id=$1 AND "
        "status='active'",
        job);
    tx.exec_params(
        "INSERT INTO duration_samples(attempt_id,job_type,size_bucket,seconds_per_segment) "
        "SELECT a.attempt_id,j.job_type,j.total_segments/10,extract(epoch FROM "
        "a.ended_at-a.created_at)/GREATEST(1,j.total_segments-a.starting_prefix) "
        "FROM attempts a JOIN jobs j USING(job_id) WHERE a.attempt_id=$1 AND j.total_segments>0 "
        "AND a.kind='primary' ON CONFLICT DO NOTHING",
        id);
  } else {
    tx.exec_params("UPDATE jobs SET last_error=$2 WHERE job_id=$1", job, body);
    if (permanent) {
      tx.exec_params("UPDATE jobs SET state='dead',updated_at=clock_timestamp() WHERE job_id=$1",
                     job);
      tx.exec_params(
          "UPDATE attempts SET status='superseded',ended_at=clock_timestamp() WHERE job_id=$1 AND "
          "status='active'",
          job);
    } else
      reconcile(tx, job);
  }
  release_slots(tx);
  tx.commit();
  log(operation, job + " attempt=" + id);
}
int Store::Impl::reap(int limit) {
  if (limit < 1 || limit > 1000) throw Error(ErrorCode::invalid, "invalid reaper limit");
  Connection c(*this);
  pqxx::work tx(*c.value);
  auto rows = tx.exec_params(
      "SELECT j.job_id FROM jobs j WHERE j.state='running' AND EXISTS "
      "(SELECT 1 FROM attempts a WHERE a.job_id=j.job_id AND a.status='active' "
      "AND a.lease_deadline<=clock_timestamp()) ORDER BY j.job_id LIMIT $1 "
      "FOR UPDATE OF j SKIP LOCKED",
      limit);
  for (const auto& row : rows) {
    auto job = row[0].as<std::string>();
    tx.exec_params("SELECT attempt_id FROM attempts WHERE job_id=$1 ORDER BY attempt_id FOR UPDATE",
                   job);
    reconcile(tx, job);
  }
  release_slots(tx);
  tx.commit();
  for (const auto& row : rows) log("reap", row[0].as<std::string>());
  return static_cast<int>(rows.size());
}
// Keep libpqxx types and ABI choices private to this translation unit.
void Store::Impl::release_slots(pqxx::work& tx) {
  auto rows = tx.exec(
      "SELECT s.slot_id FROM speculation_slots s JOIN attempts a USING(attempt_id) "
      "WHERE a.status<>'active' ORDER BY s.slot_id FOR UPDATE OF s");
  for (const auto& row : rows)
    tx.exec_params("UPDATE speculation_slots SET attempt_id=NULL WHERE slot_id=$1",
                   row[0].as<int>());
}
Attempt Store::Impl::attempt(const std::string& id) {
  require_id(id);
  Connection c(*this);
  pqxx::read_transaction tx(*c.value);
  auto rows = tx.exec_params(
      "SELECT a.*,j.payload,(extract(epoch FROM lease_deadline)*1000)::bigint deadline "
      "FROM attempts a JOIN jobs j USING(job_id) WHERE attempt_id=$1",
      id);
  if (rows.empty()) throw Error(ErrorCode::missing, "attempt not found");
  auto r = rows[0];
  return {id,
          r["job_id"].as<std::string>(),
          r["payload"].as<std::string>(),
          r["round"].as<int>(),
          r["deadline"].as<int64_t>(),
          r["starting_checkpoint"].as<std::string>(),
          r["starting_prefix"].as<int>(),
          r["kind"].as<std::string>()};
}
void Store::Impl::checkpoint(const std::string& id, const std::string& request,
                             const std::string& ref, int prefix) {
  require_id(request);
  require_text(ref, 16384, "manifest reference");
  Connection c(*this);
  pqxx::work tx(*c.value);
  auto job = lock_attempt(tx, id);
  auto existing = tx.exec_params("SELECT * FROM checkpoints WHERE checkpoint_id=$1", request);
  if (!existing.empty()) {
    const auto r = existing[0];
    if (r["attempt_id"].as<std::string>() != id || r["manifest_ref"].as<std::string>() != ref ||
        r["prefix"].as<int>() != prefix)
      throw Error(ErrorCode::conflict, "checkpoint request conflicts with recorded outcome");
    tx.commit();
    return;
  }
  auto row = tx.exec_params1(
      "SELECT a.status,a.lease_deadline>clock_timestamp() live,j.state,j.total_segments "
      "FROM attempts a JOIN jobs j USING(job_id) WHERE attempt_id=$1",
      id);
  if (row["status"].as<std::string>() != "active" || row["state"].as<std::string>() != "running" ||
      !row["live"].as<bool>())
    throw Error(ErrorCode::stale, "checkpoint attempt expired or superseded");
  if (prefix < 1 || prefix > row["total_segments"].as<int>())
    throw Error(ErrorCode::invalid, "invalid checkpoint prefix");
  tx.exec_params(
      "INSERT INTO checkpoints(checkpoint_id,job_id,attempt_id,prefix,manifest_ref) "
      "VALUES($1,$2,$3,$4,$5)",
      request, job, id, prefix, ref);
  tx.exec_params(
      "UPDATE jobs SET checkpoint_ref=$2,checkpoint_prefix=$3 WHERE job_id=$1 AND "
      "checkpoint_prefix<$3",
      job, ref, prefix);
  tx.commit();
  log("checkpoint", job + " attempt=" + id + " prefix=" + std::to_string(prefix));
}
ArtifactRoots Store::Impl::artifact_roots(int grace) {
  if (grace < 0) throw Error(ErrorCode::invalid, "negative retention");
  Connection c(*this);
  pqxx::work tx(*c.value);
  tx.exec("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");
  ArtifactRoots roots;
  for (const auto& r : tx.exec("SELECT manifest_ref FROM checkpoints c JOIN jobs j USING(job_id) "
                               "WHERE j.job_type<>'legacy' UNION SELECT result FROM jobs "
                               "WHERE state='succeeded' AND job_type<>'legacy'"))
    roots.manifests.push_back(r[0].as<std::string>());
  for (const auto& r :
       tx.exec_params("SELECT job_id,attempt_id FROM attempts WHERE status<>'active' AND "
                      "ended_at<clock_timestamp()-make_interval(secs=>$1::int)",
                      grace))
    roots.collectible_prefixes.push_back("jobs/" + r[0].as<std::string>() + "/attempts/" +
                                         r[1].as<std::string>() + "/");
  tx.commit();
  return roots;
}
std::string Store::Impl::metrics() {
  Connection c(*this);
  pqxx::read_transaction tx(*c.value);
  std::ostringstream out;
  for (const auto& r : tx.exec("SELECT state,count(*) FROM jobs GROUP BY state"))
    out << "ddtq_jobs{state=\"" << r[0].as<std::string>() << "\"} " << r[1].as<int64_t>() << "\n";
  for (const auto& r : tx.exec("SELECT status,kind,count(*) FROM attempts GROUP BY status,kind"))
    out << "ddtq_attempts{status=\"" << r[0].as<std::string>() << "\",kind=\""
        << r[1].as<std::string>() << "\"} " << r[2].as<int64_t>() << "\n";
  auto r = tx.exec1(
      "SELECT count(*) FILTER(WHERE attempt_id IS NOT NULL),count(*) FROM speculation_slots");
  out << "ddtq_speculation_slots_used " << r[0].as<int>() << "\nddtq_speculation_slots_total "
      << r[1].as<int>() << "\n";
  auto cp = tx.exec1("SELECT count(*),coalesce(sum(prefix),0) FROM checkpoints");
  out << "ddtq_checkpoints_total " << cp[0].as<int64_t>() << "\n";
  auto bytes = tx.exec1(
      "SELECT coalesce(sum((manifest_ref::jsonb->>'size')::bigint),0) FROM checkpoints c JOIN jobs "
      "j USING(job_id) WHERE j.job_type<>'legacy'");
  out << "ddtq_checkpoint_bytes_total " << bytes[0].as<int64_t>() << "\n";
  auto progress =
      tx.exec1("SELECT coalesce(sum(GREATEST(0,progress-starting_prefix)),0) FROM attempts");
  out << "ddtq_segments_computed_total " << progress[0].as<int64_t>() << "\n";
  auto latency = tx.exec1(
      "SELECT coalesce(percentile_cont(0.5) WITHIN GROUP(ORDER BY extract(epoch FROM "
      "updated_at-created_at)),0),"
      "coalesce(percentile_cont(0.95) WITHIN GROUP(ORDER BY extract(epoch FROM "
      "updated_at-created_at)),0),"
      "coalesce(percentile_cont(0.99) WITHIN GROUP(ORDER BY extract(epoch FROM "
      "updated_at-created_at)),0) FROM jobs WHERE state='succeeded'");
  for (int i = 0; i < 3; ++i)
    out << "ddtq_job_latency_seconds{quantile=\""
        << (i == 0   ? "0.5"
            : i == 1 ? "0.95"
                     : "0.99")
        << "\"} " << latency[i].as<double>() << "\n";
  return out.str();
}
template <class F>
auto database_call(F&& operation) -> decltype(operation()) {
  try {
    return operation();
  } catch (const pqxx::broken_connection&) {
    throw Error(ErrorCode::unavailable, "database unavailable");
  }
}
Store::Store(std::string url, Config config)
    : impl_(database_call([&] { return std::make_unique<Impl>(url, config); })) {}
Store::~Store() = default;
Job Store::enqueue(const std::string& q, const std::string& k, const std::string& p,
                   EnqueueMetadata metadata) {
  return database_call([&] { return impl_->enqueue(q, k, p, metadata); });
}
Job Store::get(const std::string& id) {
  return database_call([&] { return impl_->get(id); });
}
std::vector<Attempt> Store::claim(const std::string& q, const std::string& w, int n,
                                  const std::string& host) {
  return database_call([&] { return impl_->claim(q, w, n, host); });
}
Attempt Store::attempt(const std::string& id) {
  return database_call([&] { return impl_->attempt(id); });
}
void Store::checkpoint(const std::string& id, const std::string& request, const std::string& ref,
                       int prefix) {
  database_call([&] { impl_->checkpoint(id, request, ref, prefix); });
}
ArtifactRoots Store::artifact_roots(int grace) {
  return database_call([&] { return impl_->artifact_roots(grace); });
}
std::string Store::metrics() {
  return database_call([&] { return impl_->metrics(); });
}
int64_t Store::heartbeat(const std::string& id, int64_t progress) {
  return database_call([&] { return impl_->heartbeat(id, progress); });
}
void Store::complete(const std::string& id, const std::string& result) {
  database_call([&] { impl_->finish(id, "complete", result, false); });
}
void Store::fail(const std::string& id, const std::string& error, bool permanent) {
  database_call([&] { impl_->finish(id, "fail", error, permanent); });
}
int Store::reap(int limit) {
  return database_call([&] { return impl_->reap(limit); });
}
std::optional<Job> Store::existing_job(const std::string& queue, const std::string& key,
                                       const std::string& payload) {
  return database_call([&]() -> std::optional<Job> {
    require_text(queue, 128, "queue");
    require_text(key, 256, "idempotency key");
    Impl::Connection c(*impl_);
    pqxx::read_transaction tx(*c.value);
    auto rows =
        tx.exec_params("SELECT * FROM jobs WHERE queue_name=$1 AND idempotency_key=$2", queue, key);
    if (rows.empty()) return std::nullopt;
    if (rows[0]["request_fingerprint"].as<std::string>() != fingerprint(payload))
      throw Error(ErrorCode::conflict, "idempotency key was already used for another payload");
    return read_job(rows[0]);
  });
}
bool Store::completion_recorded(const std::string& id, const std::string& result) {
  return database_call([&] {
    require_id(id);
    Impl::Connection c(*impl_);
    pqxx::read_transaction tx(*c.value);
    auto rows = tx.exec_params(
        "SELECT terminal_operation,terminal_fingerprint FROM attempts WHERE attempt_id=$1", id);
    if (rows.empty()) throw Error(ErrorCode::missing, "attempt not found");
    auto row = rows[0];
    if (row[0].is_null()) return false;
    if (row[0].as<std::string>() != "complete" ||
        row[1].as<std::string>() != fingerprint("0:" + result))
      throw Error(ErrorCode::conflict, "terminal operation conflicts with recorded outcome");
    return true;
  });
}
bool Store::checkpoint_recorded(const std::string& id, const std::string& request,
                                const std::string& ref) {
  return database_call([&] {
    require_id(id);
    require_id(request);
    Impl::Connection c(*impl_);
    pqxx::read_transaction tx(*c.value);
    auto rows = tx.exec_params(
        "SELECT attempt_id,manifest_ref FROM checkpoints WHERE checkpoint_id=$1", request);
    if (rows.empty()) return false;
    if (rows[0][0].as<std::string>() != id || rows[0][1].as<std::string>() != ref)
      throw Error(ErrorCode::conflict, "checkpoint request conflicts with recorded outcome");
    return true;
  });
}
void migrate(const std::string& url, const std::string& directory) {
  pqxx::connection connection(url);
  pqxx::work tx(connection);
  tx.exec("SELECT pg_advisory_xact_lock(735291823)");
  tx.exec(
      "CREATE TABLE IF NOT EXISTS schema_migrations(version text PRIMARY KEY,digest text NOT NULL,"
      "applied_at timestamptz NOT NULL DEFAULT clock_timestamp())");
  std::vector<std::filesystem::path> paths;
  for (const auto& entry : std::filesystem::directory_iterator(directory))
    if (entry.path().extension() == ".sql") paths.push_back(entry.path());
  std::sort(paths.begin(), paths.end());
  if (paths.empty()) throw std::runtime_error("no SQL migrations found");
  for (const auto& path : paths) {
    std::ifstream file(path);
    if (!file) throw std::runtime_error("cannot read migration");
    std::string sql((std::istreambuf_iterator<char>(file)), {});
    auto version = path.filename().string();
    auto digest = fingerprint(sql);
    auto existing =
        tx.exec_params("SELECT digest FROM schema_migrations WHERE version=$1", version);
    if (!existing.empty()) {
      if (existing[0][0].as<std::string>() != digest)
        throw std::runtime_error("applied migration changed: " + version);
      continue;
    }
    tx.exec(sql);
    tx.exec_params("INSERT INTO schema_migrations(version,digest) VALUES($1,$2)", version, digest);
    log("migration", version);
  }
  tx.commit();
}
}  // namespace ddtq
