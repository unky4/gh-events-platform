# Fixture assertions (ADR-0037)

Enabled only by `--vars '{fixture: true}'`, i.e. in CI on the fixture lake built by
`tests/fixtures/gold/build_lake.py`. Each test returns the rows where gold differs from what the hand-made events in
`tests/fixtures/gold/events.py` must produce (a symmetric difference: missing rows and unexpected rows both fail).
A model that still builds but gives a different answer turns CI red. Change the events and these tests together.
