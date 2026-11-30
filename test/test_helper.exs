# Tests tagged :known_limit document a limit that a later change removes;
# they take minutes. Run them with `mix test --only known_limit`.
ExUnit.start(exclude: [:known_limit])
