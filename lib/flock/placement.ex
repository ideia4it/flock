defmodule Flock.Placement do
  @moduledoc false
  alias Flock.Groups

  def spec(child, options) do
    weight = Keyword.get(options, :weight, 1)

    if not is_integer(weight) or weight <= 0,
      do: raise(ArgumentError, "weight must be a positive integer")

    Supervisor.child_spec(child, [])
    |> Map.put(:handoff, Flock.Handoff.options(options))
    |> Map.put(:placement, %{
      group: options[:anti_affinity],
      weight: weight
    })
  end

  def candidates(namespace, lock_id), do: {namespace, :candidate, lock_id}

  # Avoid scanning every running worker on each single-node start.
  def initial_targets(state, lock_id) do
    entry = state.wanted[lock_id]

    case Groups.members({state.namespace, :ready}) do
      [_] ->
        %{lock_id => state.balancer.choose_node(entry.key, [node()])}

      _ ->
        elem(plan(state), 0)
    end
  end

  def plan(state) do
    ready = Groups.members({state.namespace, :ready}) |> MapSet.new()

    entries =
      Enum.map(state.wanted, fn {lock_id, entry} ->
        Map.merge(entry.placement, %{
          id: lock_id,
          key: entry.key,
          owner: owner(state, lock_id, entry.key)
        })
      end)

    {running, pending} = Enum.split_with(entries, & &1.owner)
    load = Enum.reduce(running, %{}, &reserve(&2, &1.owner, &1))
    move = if state.rebalance == :active and pending == [], do: move(running, load, state, ready)

    # Reserve each choice in a stable order so simultaneous claims see earlier choices.
    pending
    |> Enum.sort_by(&{-&1.weight, &1.id})
    |> Enum.reduce({%{}, load}, fn entry, {targets, current} ->
      nodes = eligible(entry, state.namespace, ready)
      target = choose(entry, nodes, current, state.balancer)
      {Map.put(targets, entry.id, target), reserve(current, target, entry)}
    end)
    |> then(fn {targets, _} -> {targets, move} end)
  end

  # Local facts come from the coordinator. Groups lag and restart empty, so they
  # only describe other nodes.
  defp owner(state, lock_id, key) do
    if Map.has_key?(state.active, lock_id) do
      node()
    else
      owner = Groups.members({state.namespace, :worker, key}) |> List.first()
      owner && node(owner)
    end
  end

  # Planning requires a ready coordinator, which can run anything it declares.
  defp eligible(entry, namespace, ready) do
    Groups.members(candidates(namespace, entry.id))
    |> Enum.filter(&MapSet.member?(ready, &1))
    |> Enum.map(&node/1)
    |> then(&[node() | &1])
    |> Enum.uniq()
    |> Enum.sort()
  end

  defp reserve(load, target, entry) do
    load
    |> Map.update({target, entry.group}, 1, &(&1 + 1))
    |> Map.update(target, entry.weight, &(&1 + entry.weight))
  end

  defp score(load, target, group) do
    count = if is_nil(group), do: 0, else: Map.get(load, {target, group}, 0)
    {count, Map.get(load, target, 0)}
  end

  defp choose(entry, nodes, load, balancer) do
    ranks = Enum.group_by(nodes, &score(load, &1, entry.group))
    {_, best} = Enum.min_by(ranks, &elem(&1, 0))
    balancer.choose_node(entry.key, best)
  end

  # Move at most one worker per snapshot. A tie must never restart a worker.
  defp move(running, load, state, ready) do
    running
    |> Enum.sort_by(& &1.id)
    |> Enum.find_value(fn entry ->
      nodes = eligible(entry, state.namespace, ready)
      source = score(load, entry.owner, entry.group)

      if Enum.any?(nodes, &improves?(source, score(load, &1, entry.group), entry)) do
        {entry.id, choose(entry, nodes, load, state.balancer)}
      end
    end)
  end

  defp improves?({count, weight}, {other_count, other_weight}, entry) do
    remaining = if is_nil(entry.group), do: 0, else: count - 1
    remaining > other_count or (remaining == other_count and weight - entry.weight > other_weight)
  end
end
