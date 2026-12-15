defmodule BotArmyDeployPipeline.DeployLedgerJobIdTest do
  @moduledoc """
  A job id the operator holds must outlive the beam that minted it.

  `JobTracker` keeps jobs in a named ETS table, and the deploy pipeline redeploys itself
  through the same path as every other bot: the launchctl kickstart in
  `deploy_bot_with_summary.sh` kills the beam that is running the deploy, and the table is
  gone. Measured 2026-12-15: `deploy.job.status` answered

      {"code":"not_found","error":"Job not found: publish-release-1797366485-29022-mini"}

  six times out of six, while `/var/log/bot_army/deploy_pipeline_pending.jsonl` on the same
  node held that deploy's line. The ledger is the durable record; it just never carried the
  job id, so there was nothing to look the caller's question up by.

  These tests point the ledger at a temp path, so they read and write nothing of the fleet's.
  """
  use ExUnit.Case, async: false

  alias BotArmyDeployPipeline.DeployLedger

  setup do
    path =
      Path.join(
        System.tmp_dir!(),
        "deploy_ledger_test_#{System.unique_integer([:positive])}.jsonl"
      )

    File.write!(path, "")
    Application.put_env(:bot_army_deploy_pipeline, :deploy_pending_path, path)
    on_exit(fn -> File.rm(path) end)
    {:ok, path: path}
  end

  # One ledger per test process, however many dispatches the test makes.
  defp ensure_ledger do
    if Process.whereis(DeployLedger), do: :ok, else: start_supervised!(DeployLedger)
  end

  defp dispatch(bot, node, version, tag, job_id) do
    ensure_ledger()
    DeployLedger.record_dispatched(bot, node, version, tag, job_id)
    # cast — wait until THIS line is on disk. Waiting for the job id is not enough:
    # two dispatches of the same id are two casts, and the first makes `=~ job_id` true
    # for both, so the second read could see one line and the test would call that order.
    eventually(fn ->
      Application.get_env(:bot_army_deploy_pipeline, :deploy_pending_path)
      |> File.read!()
      |> String.contains?(~s("version":"#{version}"))
    end)
  end

  defp eventually(fun, deadline_ms \\ 1_000) do
    cond do
      fun.() -> :ok
      deadline_ms <= 0 -> flunk("condition never became true")
      true -> Process.sleep(20) && eventually(fun, deadline_ms - 20)
    end
  end

  test "a dispatched job is findable by the id the caller was given" do
    started = System.monotonic_time(:millisecond)
    dispatch("deploy_pipeline", "mini", "0.2.47", "v0.2.47", "deploy-1797366485-29022")

    record = DeployLedger.by_job_id("deploy-1797366485-29022")

    assert record["bot"] == "deploy_pipeline"
    assert record["node"] == "mini"
    assert record["version"] == "0.2.47"
    assert record["status"] == "dispatched"
    assert is_binary(record["dispatched_at"])
    assert System.monotonic_time(:millisecond) - started < 1_000
  end

  test "an id nobody ever dispatched is nil, not an empty map" do
    ensure_ledger()
    assert DeployLedger.by_job_id("deploy-does-not-exist") == nil
  end

  test "the ledger is append-only, so the newest line for an id wins" do
    dispatch("gtd", "air", "0.1.0", "v0.1.0", "deploy-same")
    dispatch("gtd", "air", "0.1.1", "v0.1.1", "deploy-same")

    assert DeployLedger.by_job_id("deploy-same")["version"] == "0.1.1"
  end

  test "a record written before the field existed is still a record" do
    # Every line in the fleet's ledger today looks like this: no job_id key at all.
    # by_job_id/1 must not crash on it, and must not match it either.
    path = Application.get_env(:bot_army_deploy_pipeline, :deploy_pending_path)
    File.write!(path, ~s({"bot":"job_scheduler","node":"mini","status":"completed"}\n))

    ensure_ledger()
    assert DeployLedger.by_job_id("job_scheduler") == nil
  end
end
