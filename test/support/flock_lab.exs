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
end
