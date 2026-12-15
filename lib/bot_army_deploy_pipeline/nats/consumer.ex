defmodule BotArmyDeployPipeline.NATS.Consumer do
  @moduledoc """
  NATS message consumer for deploy_pipeline with split-brain routing.

  Subscribes to NATS subjects and routes messages to handlers.
  Uses standardized Reply format for request/reply patterns.

  Split-brain routing (running on both air and mini):
  - deploy.release.requested: generic (queue group load-balances)
  - deploy.release.requested.air: air-only
  - deploy.release.requested.mini: mini-only

  All request/reply handlers should return responses using Reply helpers:
  - BotArmyLibraryRuntime.NATS.Reply.ok(data) for success
  - BotArmyLibraryRuntime.NATS.Reply.error(message, code) for errors
  """

  use GenServer
  require Logger

  alias BotArmyLibraryRuntime.NATS.Requirements

  @reconnect_delay_ms 5000
  @version Mix.Project.config()[:version]

  # The job table (JobTracker) and the durable ledger (DeployLedger) are both per node.
  # The public status subjects are not: each node subscribes to `deploy.job.status` and
  # `deploy.release.status` with no queue group, so a NATS request is delivered to exactly
  # one of them, and the other node's half of the answer is invisible. Measured 2026-12-15:
  # mini created and completed `[Job deploy-1797361346-3796] Completed - verified_running=true`
  # while `make check-deploy-status JOB_ID=deploy-1797361346-3796` answered
  # `{"code":"not_found"}` six times out of six, because air took the request and air had
  # never heard of the job. "not found" has to mean no node has it, so a miss on the public
  # subject is forwarded to the peer's node-scoped subject before it is reported. The
  # scoped handler never forwards — that is what keeps two nodes from ping-ponging.
  @peer_nodes ~w(air mini)
  @peer_timeout_ms 1_500
  @node_scoped_prefixes ~w(deploy.job.status deploy.release.status)

  @doc """
  The other deploy pipeline nodes a status query may have to be forwarded to.

  Two today (air, mini). Returned as data rather than hardcoded at the call site so the
  test can ask what was asked without a broker.
  """
  @spec peer_nodes(String.t()) :: [String.t()]
  def peer_nodes(node_id), do: Enum.reject(@peer_nodes, &(&1 == node_id))

  @doc false
  # Public so a test can prove the forward with an injected request function. The real
  # caller passes `fn subject, body, timeout -> Gnat.request(conn, subject, body,
  # receive_timeout: timeout) end`. A peer that answers with an error body is not a
  # usable answer, so only `{:ok, %{body: body}}` counts and a timeout falls through.
  def ask_peer(node_id, subject, body, request, timeout_ms \\ @peer_timeout_ms) do
    Enum.find_value(peer_nodes(node_id), fn peer ->
      case request.("#{subject}.#{peer}", body, timeout_ms) do
        {:ok, %{body: reply}} when is_binary(reply) -> reply
        _other -> nil
      end
    end)
  end

  @doc "True for the node-scoped mirror of a status subject (`deploy.job.status.mini`)."
  @spec node_scoped_status?(String.t()) :: boolean()
  def node_scoped_status?(subject) do
    Enum.any?(@node_scoped_prefixes, &String.starts_with?(subject, &1 <> "."))
  end

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    Logger.info("Starting NATS consumer")

    state = %{
      subscriptions: [],
      conn: nil,
      opts: opts,
      node_id: determine_node_id()
    }

    Logger.info("Running on node: #{state.node_id}")
    {:ok, state, {:continue, :connect}}
  end

  @impl true
  def handle_continue(:connect, state) do
    case GenServer.call(BotArmyLibraryRuntime.NATS.Connection, :get_connection, 5000) do
      {:ok, conn} ->
        BotArmyLibraryRuntime.NATS.Connection.subscribe_to_status()
        Logger.info("Connected to NATS, subscribing to topics")

        subscriptions =
          [
            "deploy.release.requested",
            "deploy.release.requested.#{state.node_id}",
            # Request/reply surfaces (static subjects for request/reply handlers).
            # The scoped mirrors are exclusive (see subscribe/2) and are how the peer
            # forwards a query it could not answer locally.
            "deploy.release.status",
            "deploy.release.status.#{state.node_id}",
            "deploy.job.status",
            "deploy.job.status.#{state.node_id}"
          ]
          |> Enum.map(&subscribe(conn, &1))
          |> Enum.filter(&(not is_nil(&1)))

        # Register subjects for runtime discovery
        subjects = build_subjects(state.node_id)
        BotArmyLibraryRuntime.Registry.register("deploy_pipeline", subjects, @version)

        {:noreply, %{state | subscriptions: subscriptions, conn: conn}}

      {:error, _reason} ->
        Logger.warning("NATS connection not ready, will retry")
        Process.send_after(self(), :connect_retry, @reconnect_delay_ms)
        {:noreply, state}
    end
  end

  # Determine which node we're on (air or mini)
  defp determine_node_id do
    case System.get_env("DEPLOY_NODE_ID") do
      nil ->
        # Fallback: detect from hostname
        case System.cmd("hostname", []) do
          {hostname, 0} ->
            h = hostname |> String.trim() |> String.downcase()

            if String.contains?(h, "mini") do
              "mini"
            else
              "air"
            end

          _ ->
            "air"
        end

      node_id ->
        node_id |> String.trim() |> String.downcase()
    end
  end

  # Build subject registry for this node
  defp build_subjects(node_id) do
    [
      %{
        subject: "deploy.release.requested",
        type: :subscribe,
        description: "Generic deployments (load-balanced via queue group)"
      },
      %{
        subject: "deploy.release.requested.#{node_id}",
        type: :subscribe,
        description: "Node-specific deployments (#{node_id} only)"
      },
      %{
        subject: "deploy.release.status",
        type: :request,
        description:
          "Query release state by {bot, target, version?} — none|scheduled|in_progress|deployed|failed|deployed_unverified|unknown"
      },
      %{
        subject: "deploy.job.status",
        type: :request,
        description: "Query job status by job_id (body: {job_id: \"deploy-1234567890-xxxx\"})"
      }
    ]
    |> Enum.map(&Map.put(&1, :required, required_fields(&1.subject)))
  end

  defp subscribe(conn, subject) do
    # Generic subjects use queue group for load-balancing; node-specific are exclusive
    opts =
      if String.ends_with?(subject, ".air") or String.ends_with?(subject, ".mini") do
        []
      else
        [queue_group: "deploy_pipeline_bot"]
      end

    case Gnat.sub(conn, self(), subject, opts) do
      {:ok, sub} ->
        queue_info = if Enum.empty?(opts), do: "(exclusive)", else: "(queue group)"
        Logger.info("Subscribed to #{subject} #{queue_info}")
        sub

      {:error, reason} ->
        Logger.error("Failed to subscribe to #{subject}: #{inspect(reason)}")
        nil
    end
  end

  @impl true
  def handle_info(:connect_retry, state) do
    {:noreply, state, {:continue, :connect}}
  end

  @impl true
  def handle_info({:msg, msg}, state) do
    BotArmyLibraryRuntime.Tracing.with_consumer_span(msg.topic, Map.get(msg, :headers), fn ->
      process_message(msg, state)
    end)

    {:noreply, state}
  end

  @impl true
  def handle_info({:nats, :disconnected}, state) do
    Logger.warning("Disconnected from NATS, will reconnect")
    Process.send_after(self(), :connect_retry, @reconnect_delay_ms)
    {:noreply, %{state | subscriptions: [], conn: nil}}
  end

  @impl true
  def handle_info({:nats, :connected}, state) do
    Logger.info("Reconnected to NATS, re-subscribing")
    {:noreply, state, {:continue, :connect}}
  end

  @impl true
  def handle_info(:reconnect, state) do
    {:noreply, state, {:continue, :connect}}
  end

  defp process_message(msg, state) do
    Logger.debug("Received NATS message on subject: #{msg.topic}")

    case route_kind(msg.topic, msg.reply_to) do
      :deploy -> handle_pub_sub(msg, state)
      :request_reply -> handle_request_reply(msg, state)
      :pub_sub -> handle_pub_sub(msg, state)
    end
  end

  @doc """
  Decide how an inbound message is dispatched.

  Deploy requests (`deploy.release.requested`, `deploy.release.requested.<node>`)
  are always dispatched to the deploy skill — whether the producer used pub/sub
  or request/reply. Deciding by `reply_to` alone sent every request-style deploy
  into `handle_request_reply/2`, which only serves the status subjects: the
  request was dropped at debug level and the producer saw an empty ack while
  nothing was deployed. The bot-side `make publish-release` target uses
  `nats request`, so that path carried the fleet's normal deploy requests.
  """
  @spec route_kind(binary, binary | nil) :: :deploy | :request_reply | :pub_sub
  def route_kind(topic, reply_to) do
    cond do
      deploy_request_subject?(topic) -> :deploy
      is_binary(reply_to) and reply_to != "" -> :request_reply
      true -> :pub_sub
    end
  end

  defp deploy_request_subject?("deploy.release.requested"), do: true
  defp deploy_request_subject?("deploy.release.requested." <> _node), do: true
  defp deploy_request_subject?(_topic), do: false

  defp handle_request_reply(msg, state) do
    # The node-scoped mirror reaches the same handler as the public subject: it IS the
    # same question, asked by the peer instead of by a person. Matching on the literal
    # topic left `deploy.job.status.mini` falling through to "Unknown request/reply
    # subject", so the forward this node had just made timed out — measured 2026-12-15 in
    # mini's log: `Received NATS message on subject: deploy.job.status.mini` immediately
    # followed by `Unknown request/reply subject: deploy.job.status.mini`.
    # The message keeps its own topic (peer_answer/2 reads it to decide whether this
    # request may be forwarded again), so the scope is passed alongside, not written into.
    case status_subject(msg.topic) do
      nil ->
        Logger.debug("Unknown request/reply subject: #{msg.topic}")

      "deploy.job.status" = subject ->
        handle_job_status_request(subject, msg, state)

      "deploy.release.status" = subject ->
        handle_release_status(subject, msg, state)
    end
  end

  @doc """
  The public status subject a request belongs to, or nil when it is not one.

  A node-scoped mirror (`deploy.job.status.mini`) condenses to its public subject, so both
  reach the same handler. Everything else — including the `_INBOX` traffic that also lands
  on the request/reply path — is nil, which is why the caller keeps a debug catch-all
  instead of crashing on an unrelated subject.
  """
  @spec status_subject(String.t()) :: String.t() | nil
  def status_subject(topic) do
    condensed =
      if node_scoped_status?(topic), do: String.replace(topic, ~r/\.[^.]*$/, ""), else: topic

    if condensed in @node_scoped_prefixes, do: condensed
  end

  # The one door here that cannot answer without a field. The row is where both the refusal
  # and the advertised `required:` come from, so the two cannot drift.
  @requires %{
    "deploy.job.status" => ["job_id"],
    "deploy.release.status" => []
  }

  @doc "The fields a converted door cannot answer without (empty for every other door)."
  def required_fields(subject), do: Requirements.required(@requires, subject)

  @doc false
  # Public so a test can read the refusal without a broker: these doors publish.
  def refuse_missing(subject, params) do
    required = Requirements.required(@requires, subject)
    Requirements.refuse(subject, required, Requirements.missing(params, required))
  end

  # Handle request/reply for deploy.job.status
  # Request body: {"job_id": "deploy-1234567890-xxxx"}
  defp handle_job_status_request(subject, msg, state) do
    required = Requirements.required(@requires, subject)

    case Jason.decode(msg.body || "{}") do
      {:ok, payload} ->
        # The table is asked FIRST, before any lookup. A guard clause that accepted
        # `job_id: "  "` used to send whitespace into `JobTracker.get_job/1`, which
        # answered "not found:   " — a true statement about a job that cannot exist.
        case Requirements.missing(payload, required) do
          [] ->
            case payload["job_id"] do
              job_id when is_binary(job_id) ->
                handle_job_status_by_id(msg, job_id, state)

              # Present but the wrong type: the field was given, so this is not a missing
              # field and must not say "required".
              _other ->
                response =
                  BotArmyLibraryRuntime.NATS.Reply.error(
                    "job_id must be a string",
                    :invalid_job_id
                  )

                if msg.reply_to && state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
            end

          missing ->
            response = Requirements.refuse(subject, required, missing)
            if msg.reply_to && state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
        end

      {:error, reason} ->
        response =
          BotArmyLibraryRuntime.NATS.Reply.error("Invalid JSON: #{inspect(reason)}", :parse_error)

        if msg.reply_to && state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
    end
  end

  # Handle job status query by ID
  defp handle_job_status_by_id(msg, job_id, state) do
    case BotArmyDeployPipeline.JobTracker.get_job(job_id) do
      nil ->
        # Not on this node is not the same as not existing: the job may be in the
        # other node's table, because each node only records the deploys it ran. Ask
        # first, report second. A node-scoped request is already the peer's question,
        # so it answers from its own table and stops there.
        response =
          case peer_answer(msg, state) do
            nil ->
              # Last resort: the ledger. It is a file on this node, written before the
              # deploy script runs and updated after, so it survives the very restart that
              # empties the job table. Without this, asking about a job id that the
              # pipeline's own redeploy wiped answered "not found" for a deploy that had
              # completed seconds earlier (2026-12-15, twice).
              case BotArmyDeployPipeline.DeployLedger.by_job_id(job_id) do
                nil ->
                  BotArmyLibraryRuntime.NATS.Reply.error("Job not found: #{job_id}", :not_found)

                record ->
                  status = record["status"]

                  BotArmyLibraryRuntime.NATS.Reply.ok(%{
                    "job_id" => job_id,
                    "state" => ledger_job_state(status),
                    "bot" => record["bot"],
                    "target" => record["node"],
                    "version" => record["version"],
                    "current_step" => "Complete (from the deploy ledger)",
                    "started_at" => record["dispatched_at"],
                    # The ledger knows what the script recorded, not what a live beam is
                    # doing now. `completed` means the script's own beam check passed at
                    # the time; `completed_unverified` means exit 0 with no proof.
                    "verified_running" => status in ["completed", "reconciled"],
                    "source" => "deploy_ledger"
                  })
              end

            body ->
              body
          end

        if msg.reply_to && state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)

      job ->
        response_data = %{
          "job_id" => job.job_id,
          "state" => Atom.to_string(job.state),
          "bot" => job.bot,
          "target" => job.target,
          "version" => job.version,
          "current_step" => job.current_step,
          "started_at" => DateTime.to_iso8601(job.started_at),
          "completed_at" => if(job.completed_at, do: DateTime.to_iso8601(job.completed_at)),
          "verified_running" => job.verified_running,
          "verified_version" => job.verified_version,
          "error" => job.error
        }

        response = BotArmyLibraryRuntime.NATS.Reply.ok(response_data)
        if msg.reply_to && state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
    end
  end

  # The ledger's own words, mapped onto the door's state field. `reconciled` is the ledger
  # saying "the script's record agrees", which is what "completed" means to a caller.
  defp ledger_job_state(status) do
    case status do
      "completed" -> "completed"
      "reconciled" -> "completed"
      "reconciled_failed" -> "failed"
      "failed" -> "failed"
      "verification_failed" -> "failed"
      "completed_unverified" -> "completed"
      "reconciled_unverified" -> "completed"
      _ -> "unknown"
    end
  end

  # The job record is the first thing an operator reads. Carry the node's detail
  # (e.g. salt's "No matching sls found …") instead of the atom — measured
  # 2026-12-02, a job recorded `error=:deployment_failed` while the release was
  # already running, which sent the operator to the fallback path.
  defp fail_deploy(job_id, bot, payload, reason) do
    summary = BotArmyDeployPipeline.Deploy.error_summary(reason)
    Logger.error("[Deploy #{job_id}] Skill execution failed: #{inspect(reason)}")
    BotArmyDeployPipeline.JobTracker.fail_job(job_id, summary)

    publish_deploy_outcome("ops.deploy.failed", bot, payload, %{
      error: summary,
      job_id: job_id
    })
  end

  # Body: {"bot": "name", "target": "air", "version": "1.2.3"} — target
  # optional (defaults to this node), version optional. Merges live JobTracker
  # state with the durable DeployLedger: "is it going now?" answers from
  # JobTracker, "is it deployed?" grounds on the ledger (which survives
  # pipeline restarts).
  # `subject` is not read: this door has no required fields, so the scoped mirror and the
  # public subject take exactly the same path.
  defp handle_release_status(_subject, msg, state) do
    {response, status} =
      try do
        release_status_response(msg, state)
      rescue
        e ->
          Logger.error(
            "[ReleaseStatus] handler error: " <> Exception.format(:error, e, __STACKTRACE__)
          )

          {BotArmyLibraryRuntime.NATS.Reply.error(
             "status lookup failed: " <> Exception.message(e),
             :internal_error
           ), :internal_error}
      end

    # "none" is the honest local answer and the wrong fleet answer: the ledger and the job
    # table live on the node that ran the deploy. Forward before saying it is not there.
    response =
      if status in [nil, "none", "unknown"] do
        case peer_answer(msg, state) do
          nil ->
            response

          body ->
            case Jason.decode(body) do
              {:ok, %{"ok" => true, "data" => %{"state" => peer_state}}}
              when peer_state not in ["none", "unknown"] ->
                body

              _other ->
                response
            end
        end
      else
        response
      end

    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  end

  # Returns `{reply, state_string}`; the caller needs the state to decide whether a local
  # answer is complete enough to stop at.
  defp release_status_response(msg, state) do
    case Jason.decode(msg.body || "{}") do
      {:ok, %{"bot" => bot} = params} when is_binary(bot) and bot != "" ->
        target = params["target"] || state.node_id
        status = release_status(bot, target, params["version"])

        {BotArmyLibraryRuntime.NATS.Reply.ok(status), status["state"]}

      _ ->
        {BotArmyLibraryRuntime.NATS.Reply.error(
           ~s(bot is required: {"bot": "name", "target": "air", "version": "1.2.3"}),
           :invalid_input
         ), "invalid_input"}
    end
  end

  # A peer question, or nil when this node has nobody to ask. The node-scoped subject is
  # how the peer was asked, so a node-scoped request answers locally and goes no further.
  defp peer_answer(msg, state) do
    cond do
      is_nil(state.conn) -> nil
      node_scoped_status?(msg.topic) -> nil
      not is_nil(msg.reply_to) ->
        ask_peer(state.node_id, msg.topic, msg.body, fn subject, body, timeout ->
          Gnat.request(state.conn, subject, body, receive_timeout: timeout)
        end)

      true ->
        nil
    end
  end

  defp release_status(bot, target, requested_version) do
    requested = if is_binary(requested_version) and requested_version != "", do: requested_version

    cond do
      active = BotArmyDeployPipeline.JobTracker.find_active(bot, target) ->
        %{
          "state" => if(active.state == :pending, do: "scheduled", else: "in_progress"),
          "bot" => bot,
          "target" => target,
          "version" => active.version,
          "job_id" => active.job_id,
          "current_step" => active.current_step,
          "started_at" => DateTime.to_iso8601(active.started_at),
          "requested_version" => requested
        }

      response = resolved_state(bot, target, requested) ->
        Map.put(response, "requested_version", requested)

      true ->
        %{
          "state" => "none",
          "bot" => bot,
          "target" => target,
          "requested_version" => requested
        }
    end
  end

  # Answers the version actually asked about: when a version is requested,
  # a finished/durable record for a DIFFERENT release does not count as that
  # release's state — it surfaces as last_version/last_state context.
  defp resolved_state(bot, target, requested) do
    cond do
      finished = BotArmyDeployPipeline.JobTracker.latest_finished(bot, target) ->
        version = finished.verified_version || finished.version

        if requested && version != requested do
          ledger_response(bot, target, requested)
        else
          %{
            "state" => Atom.to_string(finished.state),
            "bot" => bot,
            "target" => target,
            "version" => version,
            "job_id" => finished.job_id,
            "verified_running" => finished.verified_running,
            "completed_at" => finished.completed_at && DateTime.to_iso8601(finished.completed_at)
          }
        end

      true ->
        ledger_response(bot, target, requested)
    end
  end

  defp ledger_response(bot, target, requested) do
    record = BotArmyDeployPipeline.DeployLedger.latest(bot, target)

    cond do
      record && requested && record["version"] != requested ->
        %{
          "state" => "none",
          "bot" => bot,
          "target" => target,
          "last_version" => record["version"],
          "last_state" => ledger_state(record["status"]),
          "source" => "deploy_ledger"
        }

      record ->
        %{
          "state" => ledger_state(record["status"]),
          "bot" => bot,
          "target" => target,
          "version" => record["version"],
          "dispatched_at" => record["dispatched_at"],
          "source" => "deploy_ledger"
        }

      true ->
        nil
    end
  end

  # Ledger statuses (dispatched -> completed|failed|reconciled|...) mapped to
  # the caller-facing state machine.
  defp ledger_state(status) do
    case status do
      "dispatched" -> "in_progress"
      "completed" -> "deployed"
      "reconciled" -> "deployed"
      "reconciled_failed" -> "failed"
      "failed" -> "failed"
      "reconciled_unverified" -> "deployed_unverified"
      "unverifiable" -> "unknown"
      _ -> "unknown"
    end
  end

  defp handle_pub_sub(msg, state) do
    case BotArmyLibraryCore.NATS.Decoder.decode(msg.body) do
      {:ok, decoded_message} ->
        route_message(decoded_message, msg.topic, msg.reply_to, state)

      {:error, reason} ->
        Logger.warning("Failed to decode message from #{msg.topic}: #{inspect(reason)}")
    end
  end

  # Message routing
  # Matches "deploy.release.requested" (generic, queue-group balanced)
  defp route_message(message, "deploy.release.requested" = topic, reply_to, state) do
    Logger.info("Received #{topic} on #{state.node_id} — dispatching to deploy skill")
    # Decoder returns the full envelope; the deploy fields live in "payload"
    payload = Map.get(message, "payload", message)
    handle_deploy_message(topic, payload, reply_to, state)
  end

  # Matches "deploy.release.requested.{node_id}" (node-specific, exclusive)
  defp route_message(message, "deploy.release.requested." <> _node = topic, reply_to, state) do
    Logger.info("Received #{topic} on #{state.node_id} — dispatching to deploy skill")
    # Decoder returns the full envelope; the deploy fields live in "payload"
    payload = Map.get(message, "payload", message)
    handle_deploy_message(topic, payload, reply_to, state)
  end

  # Catch-all for unknown subjects
  defp route_message(_message, topic, _reply_to, _state) do
    Logger.debug("Routing message from #{topic}")
  end

  defp handle_deploy_message(topic, payload, reply_to, state) do
    case BotArmyDeployPipeline.Skills.Deploy.validate(payload) do
      :ok ->
        bot = payload["bot"]
        target = payload["target"] || state.node_id
        version = payload["version"]
        request_id = payload["request_id"]

        # Inject the resolved target into the payload (2026-09-05 deploy parity):
        # the skill reads payload["target"] independently — without this, a
        # node-subject event (.mini) validated fine but the skill saw target=nil
        # and deploy.ex's Phase-1 node-discovery stub answered ["air"], so mini
        # tried to deploy to air. The consumer's resolution (event target or this
        # node's identity) is authoritative for the whole pipeline.
        payload = Map.put(payload, "target", target)

        # Dedup guard: one in-flight deploy per bot+target. A second event for
        # the same release (double-fired deploy-bot, two sessions racing) is
        # rejected here instead of racing the first — the surviving job still
        # publishes ground-truth ops.deploy.complete.
        case BotArmyDeployPipeline.JobTracker.find_active(bot, target) do
          nil ->
            # Create job tracker entry
            job_id =
              BotArmyDeployPipeline.JobTracker.create_job(bot, target, version, request_id)

            BotArmyDeployPipeline.JobTracker.update_job(
              job_id,
              :in_progress,
              "Syncing bot to #{target}"
            )

            # Ack before the async work: the producer only needs to know the job
            # was accepted, and a deploy takes minutes.
            deploy_ack(
              reply_to,
              %{
                "status" => "accepted",
                "job_id" => job_id,
                "bot" => bot,
                "target" => target,
                "version" => version,
                "request_id" => request_id
              },
              state
            )

            # Execute asynchronously — a deploy takes minutes and blocking here
            # would stall the consumer (heartbeats, registry presence)
            ctx = %{bot_id: "deploy_pipeline_bot", node: state.node_id, job_id: job_id}

            Task.start(fn ->
              case BotArmyDeployPipeline.Skills.Deploy.execute(payload, ctx) do
                {:ok, result} ->
                  Logger.info("[Deploy #{job_id}] Skill execution completed: #{inspect(bot)}")

                  # Verify the deployment. The skill returns atom keys; read both
                  # shapes so a string-keyed producer cannot silently report false.
                  verified_version =
                    result[:verified_version] || result["verified_version"] || version

                  verified_running =
                    result[:verified_running] || result["verified_running"] || false

                  BotArmyDeployPipeline.JobTracker.complete_job(
                    job_id,
                    verified_version,
                    verified_running,
                    result["error"]
                  )

                  # Emit metrics
                  emit_deploy_metric(bot, target, version, verified_running)

                  publish_deploy_outcome("ops.deploy.complete", bot, payload, %{
                    job_id: job_id,
                    verified_running: verified_running
                  })

                {:error, reason} ->
                  fail_deploy(job_id, bot, payload, reason)
              end
            end)

          active ->
            Logger.warning(
              "[Deploy] DUPLICATE REJECTED: #{bot} v#{version} -> #{target} — job #{active.job_id} (v#{active.version}) already #{active.state}"
            )

            deploy_ack(
              reply_to,
              %{
                "status" => "rejected",
                "reason" => "duplicate_in_progress",
                "existing_job_id" => active.job_id,
                "existing_version" => active.version
              },
              state
            )

            publish_deploy_outcome("ops.deploy.rejected", bot, payload, %{
              reason: "duplicate_in_progress",
              existing_job_id: active.job_id,
              existing_version: active.version
            })
        end

      {:error, reason} ->
        Logger.warning("[Deploy] #{topic} failed validation: #{inspect(reason)}")

        deploy_ack(
          reply_to,
          %{
            "status" => "rejected",
            "reason" => "invalid_payload",
            "detail" => inspect(reason)
          },
          state
        )
    end
  end

  # A deploy request made with `nats request` (as the bot-side publish-release
  # target does) gets an ack; a plain pub/sub event gets none.
  defp deploy_ack(reply_to, payload, state) when is_binary(reply_to) and reply_to != "" do
    if state.conn do
      Gnat.pub(state.conn, reply_to, BotArmyLibraryRuntime.NATS.Reply.ok(payload))
    end
  end

  defp deploy_ack(_reply_to, _payload, _state), do: :ok

  # Emit deployment metrics
  defp emit_deploy_metric(bot, target, version, verified_running) do
    state_metric = if verified_running, do: "up", else: "down"

    BotArmyLibraryRuntime.NATS.Publisher.publish("metrics.deploy.bot", %{
      "bot" => bot,
      "target" => target,
      "version" => version,
      "state" => state_metric,
      "verified_running" => verified_running,
      "timestamp" => DateTime.utc_now() |> DateTime.to_iso8601()
    })
  end

  # Announce deploy outcomes on ops.deploy.complete / ops.deploy.failed so
  # subscribers (claude_bridge subscribes ops.deploy.>) can react.
  defp publish_deploy_outcome(subject, bot, payload, extra) do
    event_payload =
      Map.merge(
        %{
          "bot" => bot || "unknown",
          "release_tag" => payload["tag"],
          "version" => payload["version"],
          "target" => payload["target"],
          "deployed_by" => "deploy_pipeline_bot"
        },
        extra
      )

    case BotArmyLibraryRuntime.NATS.Publisher.publish(subject, event_payload) do
      {:ok, _subject} ->
        Logger.info("[Deploy] Published #{subject} for #{bot}")

      {:error, reason} ->
        Logger.warning("[Deploy] Failed to publish #{subject}: #{inspect(reason)}")
    end
  end

  # Request/reply handlers
  # defp handle_task_list(msg, state) do
  #   response =
  #     case get_tasks() do
  #       {:ok, tasks} ->
  #         BotArmyLibraryRuntime.NATS.Reply.ok(%{"tasks" => tasks})
  #
  #       {:error, reason} ->
  #         BotArmyLibraryRuntime.NATS.Reply.error(inspect(reason), :list_failed)
  #     end
  #
  #   if state.conn do
  #     Gnat.pub(state.conn, msg.reply_to, response)
  #   end
  # end
end
