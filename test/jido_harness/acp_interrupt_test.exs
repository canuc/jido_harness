defmodule Jido.Harness.ACPInterruptTest do
  @moduledoc """
  An agent answers a cancelled `session/prompt` only after it has stopped, and
  some refuse a new prompt until then. An interrupted turn therefore stays
  active until its prompt is answered, so a queued turn is sent after it.
  """
  use ExUnit.Case, async: false

  alias Jido.Harness.Session

  setup do
    providers = Application.get_env(:jido_harness, :providers)
    config = Application.get_env(:jido_harness, :provider_config)
    fixture = Jido.Harness.TestHelpers.fixture_path("fake_acp_cli.py")
    dir = Path.join(System.tmp_dir!(), "jido-harness-acp-interrupt-#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)

    Application.put_env(:jido_harness, :providers, %{kimi: Jido.Harness.Adapters.Kimi})

    Application.put_env(:jido_harness, :provider_config, %{
      kimi: %{acp_path: fixture, retention: %{journal_dir: dir}}
    })

    on_exit(fn ->
      Jido.Harness.TestHelpers.cleanup_sessions()
      Jido.Harness.TestHelpers.cleanup_processes()
      restore(:providers, providers)
      restore(:provider_config, config)
      File.rm_rf!(dir)
    end)

    {:ok, log: Path.join(dir, "agent-events.log")}
  end

  test "a queued turn is sent only after the agent answers the cancelled prompt", %{log: log} do
    env = slow_cancel(log, 400, refuse_prompts: true)
    assert {:ok, session_id} = Session.start(:kimi, %{env: env})
    assert {:ok, _info} = await_ready(session_id)

    assert {:ok, first} = Session.send_message(session_id, "wait")
    assert {:ok, second} = Session.follow_up(session_id, "second")
    assert eventually(fn -> logged(log) != [] end)

    assert :ok = Session.interrupt(session_id)
    # asking again changes nothing, and does not cancel twice
    assert :ok = Session.interrupt(session_id, first)

    # the turn is still the active one while the agent stops
    assert {:ok, %{state: :running}} = Session.info(session_id)
    assert {:error, :busy} = Session.send_message(session_id, "too early")

    assert {:ok, %{status: :interrupted} = interrupted} = Session.await(session_id, first, 2_000)
    assert {:ok, %{status: :completed, text: "fixture-ok"}} = Session.await(session_id, second, 2_000)

    assert [
             %{"event" => "prompt", "text" => "wait"},
             %{"event" => "cancel"} = cancel,
             %{"event" => "cancel_answered"} = answered,
             %{"event" => "prompt", "text" => "second", "cancelling" => false}
           ] = logged(log)

    assert answered["at"] - cancel["at"] >= 0.35

    # what the agent said while it stopped belongs to the cancelled turn
    assert interrupted.text == "late-from-cancelled"
    assert Enum.all?(interrupted.events, &(&1.turn_id == first))
    assert {:ok, %{state: :idle}} = Session.info(session_id)
  end

  test "a queued turn is sent once the settle timeout passes when the agent never answers", %{log: log} do
    env = slow_cancel(log, 60_000)
    assert {:ok, session_id} = Session.start(:kimi, %{env: env, interrupt_settle_timeout_ms: 300})
    assert {:ok, _info} = await_ready(session_id)

    assert {:ok, first} = Session.send_message(session_id, "wait")
    assert {:ok, second} = Session.follow_up(session_id, "second")
    assert eventually(fn -> logged(log) != [] end)

    # taken before the interrupt, so the settle timer cannot have started earlier
    interrupted_at = System.os_time(:microsecond) / 1_000_000
    assert :ok = Session.interrupt(session_id)
    assert {:ok, %{status: :interrupted}} = Session.await(session_id, first, 2_000)
    assert {:ok, %{status: :completed, text: "fixture-ok"}} = Session.await(session_id, second, 2_000)

    assert [
             %{"event" => "prompt", "text" => "wait"},
             %{"event" => "cancel"},
             %{"event" => "prompt", "text" => "second"} = prompt
           ] = logged(log)

    assert prompt["at"] - interrupted_at >= 0.3

    assert {:ok, events} = Session.replay(session_id, limit: 1_000)

    assert %{payload: %{"reason" => "interrupted", "timeout" => "interrupt_settle"}} =
             Enum.find(events, &(&1.type == :turn_interrupted and &1.turn_id == first))
  end

  test "an agent that answers the cancel at once ends the turn as before", %{log: log} do
    assert {:ok, session_id} = Session.start(:kimi, %{env: %{"HARNESS_FIXTURE_EVENT_LOG" => log}})
    assert {:ok, _info} = await_ready(session_id)

    assert {:ok, first} = Session.send_message(session_id, "wait")
    assert {:ok, second} = Session.follow_up(session_id, "second")
    assert eventually(fn -> logged(log) != [] end)

    started = System.monotonic_time(:millisecond)
    assert :ok = Session.interrupt(session_id)
    assert {:ok, %{status: :interrupted}} = Session.await(session_id, first, 2_000)
    assert {:ok, %{status: :completed}} = Session.await(session_id, second, 2_000)
    assert System.monotonic_time(:millisecond) - started < 2_000

    assert ["prompt", "cancel", "prompt"] = Enum.map(logged(log), & &1["event"])
  end

  test "an error answer to the cancelled prompt is an interruption, not a failure", %{log: log} do
    env = log |> slow_cancel(100) |> Map.put("HARNESS_FIXTURE_CANCEL_ERROR", "1")
    assert {:ok, session_id} = Session.start(:kimi, %{env: env})
    assert {:ok, _info} = await_ready(session_id)

    assert {:ok, turn_id} = Session.send_message(session_id, "wait")
    assert eventually(fn -> logged(log) != [] end)
    assert :ok = Session.interrupt(session_id)

    assert {:ok, %{status: :interrupted, error: nil}} = Session.await(session_id, turn_id, 2_000)
    assert {:ok, events} = Session.replay(session_id, limit: 1_000)

    assert %{payload: %{"reason" => "interrupted", "error" => "fixture request cancelled"}} =
             Enum.find(events, &(&1.type == :turn_interrupted))

    assert {:ok, %{state: :idle}} = Session.info(session_id)
  end

  test "an approval asked for or pending at interrupt is denied while the turn settles", %{log: log} do
    env = Map.put(slow_cancel(log, 600), "HARNESS_FIXTURE_STEERING", "1")
    assert {:ok, session_id} = Session.start(:kimi, %{env: env})
    assert {:ok, _info} = await_ready(session_id)

    assert {:ok, turn_id} = Session.send_message(session_id, "request approval")
    assert {:ok, %{pending_approvals: 1}} = await_approval(session_id)

    assert :ok = Session.interrupt(session_id)
    assert {:ok, %{state: :running, pending_approvals: 0}} = Session.info(session_id)
    # the interrupted turn takes no more input
    assert {:error, :no_active_turn} = Session.steer(session_id, "late input")

    assert {:ok, %{status: :interrupted}} = Session.await(session_id, turn_id, 2_000)
    assert {:ok, %{state: :idle, pending_approvals: 0}} = Session.info(session_id)

    assert {:ok, events} = Session.replay(session_id, limit: 1_000)

    assert Enum.any?(events, &(&1.type == :approval_resolved and &1.payload["decision"] == "deny"))
  end

  test "an agent that ends the prompt with end_turn when its permission is denied still reports an interruption", %{
    log: log
  } do
    # The client answers the pending permission "cancelled" before it sends
    # session/cancel, and this agent takes that answer for the end of the turn.
    env = Map.put(slow_cancel(log, 600), "HARNESS_FIXTURE_CANCELLED_PERMISSION_ENDS_TURN", "1")
    assert {:ok, session_id} = Session.start(:kimi, %{env: env})
    assert {:ok, _info} = await_ready(session_id)

    assert {:ok, turn_id} = Session.send_message(session_id, "request approval")
    assert {:ok, queued_id} = Session.follow_up(session_id, "after")
    assert {:ok, %{pending_approvals: 1}} = await_approval(session_id)
    assert :ok = Session.interrupt(session_id)

    assert {:ok, %{status: :interrupted, error: nil, text: "denied"}} = Session.await(session_id, turn_id, 2_000)
    assert {:ok, %{status: :completed, text: "fixture-ok"}} = Session.await(session_id, queued_id, 2_000)

    assert {:ok, events} = Session.replay(session_id, limit: 1_000)

    assert [%{payload: %{"stop_reason" => "end_turn"}}] =
             Enum.filter(events, &(&1.turn_id == turn_id and &1.type == :turn_interrupted))

    refute Enum.any?(events, &(&1.turn_id == turn_id and &1.type == :turn_completed))
  end

  test "closing a session whose turn is settling does not wait for the agent", %{log: log} do
    assert {:ok, session_id} = Session.start(:kimi, %{env: slow_cancel(log, 60_000)})
    assert {:ok, _info} = await_ready(session_id)

    assert {:ok, turn_id} = Session.send_message(session_id, "wait")
    assert {:ok, queued_id} = Session.follow_up(session_id, "never starts")
    assert eventually(fn -> logged(log) != [] end)
    assert :ok = Session.interrupt(session_id)

    assert :ok = Session.close(session_id)
    assert {:ok, %{status: :interrupted}} = Session.await(session_id, turn_id, 2_000)
    assert {:ok, %{status: :interrupted}} = Session.await(session_id, queued_id, 2_000)
    assert {:ok, %{state: :closed}} = Session.info(session_id)
    # closing may end the agent before it reads the cancel, but never sends the queued prompt
    assert [%{"event" => "prompt", "text" => "wait"} | rest] = logged(log)
    refute Enum.any?(rest, &(&1["event"] == "prompt"))
  end

  test "a turn runtime timeout still fails the turn and frees the session at once" do
    # the limit applies to the next turn as well, so leave room for a busy machine
    assert {:ok, session_id} = Session.start(:kimi, %{turn_runtime_timeout_ms: 1_500})
    assert {:ok, _info} = await_ready(session_id)

    assert {:ok, turn_id} = Session.send_message(session_id, "wait")

    assert {:ok, %{status: :failed, error: %Jido.Harness.Error{category: :timeout}}} =
             Session.await(session_id, turn_id, 5_000)

    assert {:ok, next_id} = Session.send_message(session_id, "next")
    assert {:ok, %{status: :completed, text: "fixture-ok"}} = Session.await(session_id, next_id, 5_000)
  end

  test "the settle timeout must be a positive integer" do
    for invalid <- [0, -1, "10", :infinity] do
      assert {:error, %Jido.Harness.Error{}} = Session.start(:kimi, %{interrupt_settle_timeout_ms: invalid})
    end

    assert {:ok, session_id} = Session.start(:kimi, %{interrupt_settle_timeout_ms: 1_000})
    assert {:ok, _info} = await_ready(session_id)
  end

  defp slow_cancel(log, delay_ms, options \\ []) do
    env = %{"HARNESS_FIXTURE_EVENT_LOG" => log, "HARNESS_FIXTURE_CANCEL_DELAY_MS" => Integer.to_string(delay_ms)}

    if options[:refuse_prompts],
      do: Map.put(env, "HARNESS_FIXTURE_CANCEL_REFUSES_PROMPTS", "1"),
      else: env
  end

  defp logged(log) do
    case File.read(log) do
      {:ok, content} -> content |> String.split("\n", trim: true) |> Enum.map(&Jason.decode!/1)
      {:error, :enoent} -> []
    end
  end

  defp await_ready(session_id, attempts \\ 100)
  defp await_ready(_session_id, 0), do: {:error, :timeout}

  defp await_ready(session_id, attempts) do
    case Session.info(session_id) do
      {:ok, %{state: :idle, provider_session_id: id}} = result when is_binary(id) ->
        result

      _ ->
        Process.sleep(20)
        await_ready(session_id, attempts - 1)
    end
  end

  defp await_approval(session_id, attempts \\ 100)
  defp await_approval(_session_id, 0), do: {:error, :timeout}

  defp await_approval(session_id, attempts) do
    case Session.info(session_id) do
      {:ok, %{pending_approvals: 1}} = result ->
        result

      _ ->
        Process.sleep(20)
        await_approval(session_id, attempts - 1)
    end
  end

  defp eventually(condition, attempts \\ 100)
  defp eventually(_condition, 0), do: false

  defp eventually(condition, attempts) do
    if condition.() do
      true
    else
      Process.sleep(10)
      eventually(condition, attempts - 1)
    end
  end

  defp restore(key, nil), do: Application.delete_env(:jido_harness, key)
  defp restore(key, value), do: Application.put_env(:jido_harness, key, value)
end
