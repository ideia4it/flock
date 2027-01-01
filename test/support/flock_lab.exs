defmodule FlockLab do
  def config do
    [
      hostname: "127.0.0.1",
      username: "postgres",
      password: System.get_env("PGPASSWORD", "postgres"),
      database: "postgres",
      port: String.to_integer(System.get_env("PGPORT", "5432"))
    ]
  end

  def eventually(check, attempts \\ 150)
  def eventually(check, 0), do: raise("condition failed: #{inspect(check.())}")

  def eventually(check, attempts) do
    if check.() do
      true
    else
      receive do
      after
        5 -> eventually(check, attempts - 1)
      end
    end
  end

  # Traps exits before blocking, so only a kill can end it during init.
  def blocked_init(parent) do
    {Agent,
     fn ->
       Process.flag(:trap_exit, true)
       send(parent, {:initializing, self()})

       receive do
         :open -> :opened
       end
     end}
  end

  def locked?(probe, namespace, key) do
    lock_id = Flock.Session.id(namespace, key)

    case Postgrex.query!(probe, "SELECT pg_try_advisory_lock($1)", [lock_id]).rows do
      [[true]] ->
        Postgrex.query!(probe, "SELECT pg_advisory_unlock($1)", [lock_id])
        false

      [[false]] ->
        true
    end
  end
end
