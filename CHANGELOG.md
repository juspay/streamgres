# Changelog

## 0.1.1

### Changed

- The read call is renamed `load_and_sync` → `load_live`: `Streamgres::load_live`, its builder `LoadLive`, and the Diesel adapter's `streamgres::diesel::LoadLive` with `.load_live(&sg)`.

### Deprecated

- `Streamgres::load_and_sync`, `streamgres::LoadAndSync` and `streamgres::diesel::LoadAndSync` still work and forward to the new names, with a deprecation warning. They will be removed in 0.2.0.

## 0.1.0

- First release.
