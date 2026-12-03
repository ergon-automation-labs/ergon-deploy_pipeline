defmodule BotArmyDeployPipeline.DeployTest do
  @moduledoc """
  A failed deploy must say why.

  Measured 2026-12-02: job `deploy-1796252744-29329` recorded
  `state=failed, error=:deployment_failed` while the release was already running —
  the correctly-named concurrent event had deployed it. The diagnosis
  (`No matching sls found for 'bots.bot_army_claude_bridge_bot'`) lived only in the
  log, so the job record sent the operator to the fallback path.

  These pin the two halves of the fix: the script's output yields the diagnosing
  line, and the failure tuple survives to the job record instead of collapsing to
  an atom.
  """
  use ExUnit.Case, async: true

  alias BotArmyDeployPipeline.Deploy

  # Verbatim tail of /var/log/bot_army/deploy_pipeline_bot.log for that job.
  @failed_output """
  \e[0;34m════════════════════════════════════════\e[0m
  \e[0;34mBot Deployment: bot_army_claude_bridge → air\e[0m
  \e[0;34m════════════════════════════════════════\e[0m

  \e[1;33m⚠️  Could not read services:bots:bot_army_claude_bridge:enabled for air — continuing unverified\e[0m

  [apply] air <- bots.bot_army_claude_bridge_bot (release v0.5.10)
  [apply] local-minion mode: air is the target — applying bots.bot_army_claude_bridge_bot via salt-call
  \e[0;31m✗ Bot deployment failed\e[0m

  \e[1;33mSalt State Failures (searching for failed states):\e[0m

    deploy lease acquired: air (bot_army@abby-air:41154)
    local: ["No matching sls found for 'bots.bot_army_claude_bridge_bot' in env 'base'"]
  """

  @success_output """
  [apply] air <- bots.claude_bridge_bot (release v0.5.10)
  ✓ Release verified: v0.5.10
  ✓ Beam runs v0.5.10
  """

  describe "failure_tail/1" do
    test "carries the line that names the fault" do
      tail = Deploy.failure_tail(@failed_output)

      assert tail =~ "No matching sls found for 'bots.bot_army_claude_bridge_bot'"
      refute tail =~ "\e[", "ANSI escapes must not reach the job record"
    end

    test "prefers the diagnosis over the banner" do
      refute Deploy.failure_tail(@failed_output) =~ "Bot Deployment: bot_army_claude_bridge"
    end

    test "says nothing when the output contains no diagnosis" do
      # On success there is nothing to report: falling back to the last line keeps a
      # blank error from looking like a cause.
      refute Deploy.failure_tail(@success_output) =~ "No matching sls found"
      assert Deploy.failure_tail(@success_output) == "✓ Beam runs v0.5.10"
    end

    test "caps the detail so a failed state dump cannot become the record" do
      assert String.length(Deploy.failure_tail(String.duplicate("error ", 500))) <= 400
    end

    test "tolerates a non-binary reason" do
      assert Deploy.failure_tail(nil) == ""
      assert Deploy.failure_tail({:error, :nope}) == ""
    end
  end

  describe "error_summary/1" do
    test "a node failure reaches the record with its detail" do
      reason =
        {:deployment_failed,
         [{:error, "air", {:deployment_failed, 1, "local: [\"No matching sls found\"]"}}]}

      summary = Deploy.error_summary(reason)

      assert summary =~ "air:"
      assert summary =~ "No matching sls found"
    end

    test "a single-node detail is used verbatim" do
      assert Deploy.error_summary({:deployment_failed, 1, "salt refused the state"}) ==
               "salt refused the state"
    end

    test "the erased atom is still readable, not blank" do
      # What the job recorded before this change. Pinned so a future refactor cannot
      # silently go back to a summary that names nothing.
      assert Deploy.error_summary(:deployment_failed) == ":deployment_failed"
      refute Deploy.error_summary(:deployment_failed) == ""
    end
  end

  describe "verification_summary/1" do
    test "only a confirmed beam counts as verified" do
      assert Deploy.verification_summary(%{"air" => true})
    end

    test "an unverified node is not reported as verified" do
      # :unverified means the script accepted exit 0 without reading the beam.
      refute Deploy.verification_summary(%{"air" => :unverified})
      refute Deploy.verification_summary(%{"air" => true, "mini" => :unverified})
      refute Deploy.verification_summary(%{})
      refute Deploy.verification_summary(nil)
    end
  end
end
