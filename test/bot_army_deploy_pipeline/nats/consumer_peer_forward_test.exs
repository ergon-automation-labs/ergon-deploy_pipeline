defmodule BotArmyDeployPipeline.NATS.ConsumerPeerForwardTest do
  @moduledoc """
  A status query that lands on the wrong node must not answer "not found".

  The job table is per node: each pipeline records the deploys it ran, in an ETS table it
  owns, backed by a ledger file on its own disk. The status subjects are fleet-wide
  (`deploy.job.status`, `deploy.release.status`) and both nodes subscribe without a queue
  group, so a NATS request is delivered to exactly one of them — a coin toss for which half
  of the fleet's answer you get.

  Measured 2026-12-15, deploying job_scheduler to mini:

      mini  deploy_pipeline.log: [Job deploy-1797361346-3796] Created for job_scheduler@0.1.78 -> mini
      mini  deploy_pipeline.log: [Job deploy-1797361346-3796] Completed - verified_running=true
      air   6x `deploy.job.status` → {"code":"not_found","error":"Job not found: deploy-1797361346-3796"}

  The deploy had landed and been verified; the operator was told the job did not exist, six
  times in six tries. So a miss on the public subject is forwarded to the peer's node-scoped
  subject (`deploy.job.status.mini`) before it is reported, and the node-scoped handler never
  forwards — that is what keeps the two nodes from ping-ponging.

  These tests run the forward with an injected request function: no broker, no salt.
  """
  use ExUnit.Case, async: true

  alias BotArmyDeployPipeline.NATS.Consumer

  defp recording_request(replies) do
    me = self()

    fn subject, body, timeout ->
      send(me, {:asked, subject, body, timeout})

      case Map.fetch(replies, subject) do
        {:ok, reply} -> {:ok, %{body: reply}}
        :error -> {:error, :timeout}
      end
    end
  end

  describe "which node gets asked" do
    test "the peer is the other node, not both and not itself" do
      assert Consumer.peer_nodes("air") == ["mini"]
      assert Consumer.peer_nodes("mini") == ["air"]
    end
  end

  describe "a miss on the public subject is forwarded before it is reported" do
    test "the peer's answer is returned verbatim" do
      answered = ~s({"ok":true,"data":{"job_id":"deploy-1","state":"completed"}})
      request = recording_request(%{"deploy.job.status.mini" => answered})

      assert Consumer.ask_peer("air", "deploy.job.status", ~s({"job_id":"deploy-1"}), request) ==
               answered

      assert_received {:asked, "deploy.job.status.mini", ~s({"job_id":"deploy-1"}), 1500}
    end

    test "a peer that does not answer leaves the miss as a miss" do
      request = recording_request(%{})

      assert Consumer.ask_peer("air", "deploy.job.status", ~s({"job_id":"deploy-1"}), request) ==
               nil

      assert_received {:asked, "deploy.job.status.mini", _, _}
    end

    test "a peer that answers an error body is not an answer" do
      # An error body from the peer would be a *lie* forwarded with this node's authority,
      # so it is dropped and the caller gets its own local answer.
      request = fn _subject, _body, _timeout -> {:ok, :not_a_map} end
      assert Consumer.ask_peer("air", "deploy.job.status", "{}", request) == nil
    end
  end

  describe "the node-scoped mirror reaches the same handler" do
    # Before this, `handle_request_reply/2` matched the literal topic strings, so the
    # forward arrived and fell through to "Unknown request/reply subject" — mini's log,
    # 2026-12-15 13:26:00, two debug lines 0 ms apart. The forward then timed out and the
    # caller still got "not found", for a job that had just been created on that node.
    test "both mirrors condense to their public subject" do
      assert Consumer.status_subject("deploy.job.status.mini") == "deploy.job.status"
      assert Consumer.status_subject("deploy.release.status.air") == "deploy.release.status"
    end

    test "the public subjects are their own subject" do
      assert Consumer.status_subject("deploy.job.status") == "deploy.job.status"
      assert Consumer.status_subject("deploy.release.status") == "deploy.release.status"
    end

    test "anything else is nil, so the caller's debug catch-all still catches it" do
      # The request/reply path also carries subjects with a reply inbox that are not
      # status doors. A CaseClauseError there would take down the consumer.
      assert Consumer.status_subject("events.fitness.workout.logged") == nil
      assert Consumer.status_subject("deploy.job.statusx.mini") == nil
      assert Consumer.status_subject("_INBOX.abc123") == nil
    end
  end

  describe "the node-scoped mirror is not a loop" do
    test "status subjects have a node-scoped mirror; anything else does not" do
      assert Consumer.node_scoped_status?("deploy.job.status.mini")
      assert Consumer.node_scoped_status?("deploy.release.status.air")

      refute Consumer.node_scoped_status?("deploy.job.status")
      refute Consumer.node_scoped_status?("deploy.release.status")
      # A subject that merely starts with the words is not a mirror.
      refute Consumer.node_scoped_status?("deploy.job.statusx.mini")
    end
  end
end
