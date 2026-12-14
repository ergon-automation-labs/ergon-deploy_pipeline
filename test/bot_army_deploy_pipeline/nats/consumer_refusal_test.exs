defmodule BotArmyDeployPipeline.NATS.ConsumerRefusalTest do
  @moduledoc """
  `deploy.job.status` answered `"Request must include job_id" :invalid_request` — a code that
  says the request was malformed rather than naming the one field that was absent, and a
  sentence that did not say the field was missing.

  It now answers from a row in `@requires`: `code: "missing_fields"`, `missing: ["job_id"]`,
  and the `origin` the consumer recorded inside `Tracing.with_consumer_span`. The same row
  also supplies the `required:` on the subject list the bot registers.

  A `job_id` that is present but blank is missing; one that is present but not a string was
  given, wrongly, and keeps a sentence of its own rather than borrowing the table's.

  NOTE: this file asks `refuse_missing/2`, which is the table, not the door. The first
  version of this change left the old `job_id != ""` guard clause in front of the table, so
  `{"job_id": "  "}` still reached the lookup and answered "Job not found:   " — and these
  tests could not see it, because they never went through the door. Only the live probe did.
  The door's flow is private and needs a connection, so the guard was removed instead of
  tested; the live probe is the evidence.
  """
  use ExUnit.Case, async: true

  alias BotArmyDeployPipeline.NATS.Consumer

  defp refusal(subject, params) do
    subject |> Consumer.refuse_missing(params) |> Jason.decode!()
  end

  describe "a status query that names no job is refused by name" do
    test "the field and the contract are named" do
      body = refusal("deploy.job.status", %{})

      assert body["ok"] == false
      assert body["code"] == "missing_fields"
      assert body["missing"] == ["job_id"]
      assert body["error"] == "deploy.job.status needs job_id; missing: job_id"
    end

    test "a blank or whitespace job_id is missing, not a job" do
      for value <- [nil, "", "   ", "\n\t"] do
        body = refusal("deploy.job.status", %{"job_id" => value})

        assert body["code"] == "missing_fields", "job_id #{inspect(value)} was accepted"
        assert body["missing"] == ["job_id"]
      end
    end

    test "a release status query needs nothing" do
      assert Consumer.required_fields("deploy.release.status") == []
    end
  end

  describe "the refusal says who asked" do
    test "an undeclared sender is null, never a guess" do
      assert refusal("deploy.job.status", %{})["origin"] == %{"bot" => nil, "node" => nil}
    end

    test "a sender the consumer already recorded is named" do
      BotArmyLibraryRuntime.Correlation.remember([
        {"x-source-bot", "deploy-pipeline"},
        {"x-source-node", "air"}
      ])

      on_exit(fn -> BotArmyLibraryRuntime.Correlation.remember([]) end)

      assert refusal("deploy.job.status", %{})["origin"] == %{
               "bot" => "deploy-pipeline",
               "node" => "air"
             }
    end
  end

  describe "the advertised contract" do
    test "each door publishes exactly the fields it refuses without" do
      # `build_subjects/1` is what `Registry.register/3` is handed; it is private, so this
      # asserts the one function it reads.
      assert Consumer.required_fields("deploy.job.status") == ["job_id"]
      assert Consumer.required_fields("deploy.release.requested") == []
      assert Consumer.required_fields("deploy.release.requested.mini") == []
    end
  end
end
