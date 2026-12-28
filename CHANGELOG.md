# Changelog

## 0.4.5 (unreleased)

- Replay stored atomic batches through aborted transactions during blocking
  and bounded sink recovery. `AllDurable` publishes every durable append.
  `CommittedOnly` stages each group and applies its commit or abort decision.
  Ordinary reads still omit aborted records, and missing batches still stop
  recovery. Public APIs and on-disk formats are unchanged.

## 0.4.4 (unreleased)

- Wake the responsible durable sink worker for checkpoint and atomic decision
  waits. Asynchronous appends retain their 10 ms batching window.
  Failed callbacks retain their own backoff and checkpoints still require
  successful application or proof of an existing commit.
- During blocking recovery, wait for separate atomic decisions only in
  `CommittedOnly` mode. Replaying committed groups in `AllDurable` mode
  previously timed out after the append was already applied.
- Add [per-append checkpoint timing](docs/BENCHMARKING.md) to the benchmark
  harness. Public APIs and on-disk formats are unchanged.

## 0.4.3

- `StreamEngine::truncate_partition` now returns `EngineError::OperationBusy`
  when an in-flight append starts at the requested stable end. The checkpoint
  stays unchanged. A later retention pass can retry after the append settles.
  Invalid boundaries and uncertain write outcomes still fail. The journal and
  pack formats are unchanged.

## 0.4.2

This release brings the 0.4.0 and 0.4.1 changes to all eleven published
crates together. The storage facade and benchmark harness remain unpublished.

### Dependencies

- Refresh the workspace lock to use `serde`, `serde_core` and `serde_derive`
  1.0.230 and `pin-project-lite` 0.2.19 after the previous versions were yanked.
- Update the locked `serde_json` to 1.0.157 for fixes to JSON deserialization.
  Storage formats and server feature defaults are unchanged.

### Retention

- Release sealed RF1 packs shared by multiple partitions once each durable
  checkpoint covers its records. Each pack waits on one partition at a time.
  Reopen restores ownership from the existing indexes without a migration.

### Embedded recovery

- Add opt-in content-bound native generations for local RF1 storage with
  validated reopen and bounded physical retention. Retained WAL and its
  original sequence survive a completed retirement and reopen. The existing
  extent and coordinator formats remain compatible. See
  [Native generation](docs/NATIVE-GENERATION.md).

## 0.3.0

This release aligns all eleven public crates at `0.3.0`.

### Compatibility

- `SequencerError::ReservationProposalChanged` and
  `EngineError::OperationBusy` add variants to previously exhaustive public
  enums. Downstream exhaustive matches must handle these variants. The new
  `0.3` version line separates this Rust API change from compatible `0.2`
  dependency updates.
- The storage facade `shard-stream-storage` and benchmark harness
  `shard-stream-bench` inherit the workspace version but remain unpublished.

### Embedded recovery and queries

- Add owned recovery and bounded replay continuation APIs retaining the
  original directory ownership, operation expiry, cumulative work limits and
  entered-work cleanup. See [`docs/SHARDLOG.md`](docs/SHARDLOG.md) and
  [`docs/BOUNDED-RESUME.md`](docs/BOUNDED-RESUME.md) for their scope and
  remaining consumer responsibilities.
- Add retained negative query-source observations so a composing host can
  reject an invalidated source. These observations do not establish indexed
  replay, query completeness, authenticated placement or serving permission;
  see [`docs/QUERY-LINEAGE.md`](docs/QUERY-LINEAGE.md).
- Preserve the public single-node RF1 product boundary. The new recovery and
  observation APIs do not add a distributed host or establish private HA
  qualification.

### Security

- Raise the direct Rustls minimum to `0.23.46` and update the workspace lock
  to Rustls `0.23.46`, rustls-webpki `0.103.16` and webpki-root-certs `1.0.10`
  to address inherited TLS, certificate-validation and root-certificate
  advisories. The normal resolution also updates the required AWS-LC pair to
  aws-lc-rs `1.18.2` and aws-lc-sys `0.46.0`. Existing TLS feature and provider
  selections remain unchanged.
- Update quinn-proto to `0.11.19` to address five inherited QUIC advisories,
  preserving the existing transport and crypto feature selections.
- Update h2 to `0.4.16` to address the inherited HTTP/2 empty DATA-frame
  resource-exhaustion advisory.

- Update the workspace lock to `url` `2.5.9` and `form_urlencoded` `1.2.3` to
  address RUSTSEC-2026-0592. Move `chacha20` to the unyanked `0.10.2` release
  ([#5](https://github.com/d-tietjen/shard-stream/pull/5)).
