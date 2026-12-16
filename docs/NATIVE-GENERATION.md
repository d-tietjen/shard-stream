# Content-bound native generation

`StreamEngine::initialize_native_generation` explicitly initializes fresh,
local RF1 storage on Unix. It refuses legacy data and an existing or incomplete
initializer. Retain the returned engine's `native_generation_id` independently
of its data directory, and pass that expected ID to
`StreamEngine::reopen_native_generation`. Reopening never initializes missing
generation metadata.

This opt-in profile preserves the existing SSE8 extent and SSJ3 coordinator
encodings. `NATIVE-GENERATION-v1` is a separate, strictly parsed SSG1 snapshot
containing the original random generation ID, physical shard/lane mapping,
revision, and an ordered set of actual native file obligations. Each obligation
is either a durable zero-prefix pre-creation plan or a committed byte length
and BLAKE3 digest for that exact coordinator file or shard/pack sequence. A UUID,
inode or coordinator file's presence alone supplies no continuity proof.

The original writers hash their actual encoded header/payload/checksum bytes.
Before a write they reserve a finite observer ticket and record physical entry.
Complete writes move those same reservations into tickets retained through the
existing shard sync queue. After the real data sync, and before acknowledging
success, the concrete engine manager settles the ordered prefix chain using a
checked candidate snapshot: write and sync its private temporary file, rename
over the actual old snapshot in the same retained directory, and sync that
directory. Original directory ownership remains alive through every writer and
ticket. Control-journal group results use the same post-sync settlement boundary.
Rotation synchronizes old packs; each outstanding ticket still names its own
exact pack obligation even when a newer descriptor supplies a grouped fence.

Reopening first acquires the actual root owner and all existing shard leases.
It then validates every committed prefix and the complete bounded native file
layout. Before the FIRST native scanner, the same owner admits all complete
physical file lengths, including valid or torn unacknowledged tails, and the
finite native frame/index/sort projections. The conservative reopen byte charge
is the actual initial metadata read plus all committed prefix reads plus twice
the full native file lengths (native scan and post-repair writer hash). An
oversized input refuses before any scanner can repair a tail, allocate decoded
indexes, create an empty pack or clean pending deletions. The actual scanners
retain that same admission, check original descriptor/length identity, charge
all real positioned read attempts including Interrupted, and admit complete
frame copies/decoded values/index slots before use. Short reads do not renew
the original call cap. Native checksums, duplicate refusal and active/sealed tail
repair rules remain unchanged. Missing, shortened, changed or unrecorded retained WAL
refuses. A valid unacknowledged tail may retain ordinary native recovery behavior;
it does not supply an original acknowledged record receipt or host admission.
Every valid recovered tail is itself synchronized and anchored before the
engine becomes visible, so a later cached producer success cannot bypass the
ledger simply because it performs no new append.
Recognizable generation directories refuse legacy engine, journal, shard and
owned-recovery repair routes. Lower neutral observer traits themselves grant no
generation identity, authentication, directory custody or serving permission.
Each shard's durable `.native-generation-required-v1` refusal marker lets the
existing bounded RawDir scanner reject unsupported pinned opening before its
cleanup or repair. This empty marker supplies no content or identity proof.
Owned census inspects profile presence using its original charged directory
budget and absolute expiry; it does not add profile absence to restore plans.

`NativeGenerationLimits` bounds file obligations, old-plus-candidate encoded
wire buffers (max_encoded_snapshot_bytes), outstanding physical tickets,
cumulative reopen metadata/prefix/scanner/hash bytes and read attempts
(including interrupted attempts), and the fixed read buffer. The encoded axis
counts only the old and candidate wire buffers; decoded prefix vectors are
separately bounded by max_files, and pending-ticket values by their own slot
limit. Native decoded/index slots and stable-sort work derive checked finite
ceilings from the full admitted source lengths and actual minimum native frame
sizes. These logical value/byte projections exclude allocator/hash-table/RSS
overhead. A separate live metadata publication comparison uses a finite read
context; construction requires its byte cap to fit the largest permitted old
snapshot (72 + 54 * max_files), BEFORE root creation. This does not reset any
reopening operation's read/call allowance or guarantee physical I/O succeeds. File
enumeration derives a checked finite bound from file/shard limits. Group slots
and their ticket vector are reserved before the group's native writes. Pending
chain settlement performs at most the checked square of the finite ticket
limit in comparisons. These are source-visible logical limits; they do not
bound process RSS, kernel allocations, filesystem quota or synchronous I/O time.
There is no added timeout, retry budget or inferred physical elapsed bound.

Each installed native-file writer retains its private BLAKE3 Hasher in one
fixed heap allocation. The actual writer allocates its typed slot before the
original observer's writer-open callback, then moves that callback's exact
Hasher into the slot without another allocation. Until initialization, the
slot owns only its allocation; the original caller still owns the native file,
and the original observer retains the generation and directory custody. The
same pointer moves with the writer and active/retired pack; there is no added
allocation at append, sync, retirement or physical unlink. The public recovered
writer-start value and its Hasher remain unchanged.

The installed manager's planned-file count bounds these writer allocations by
max_files. Construction checks the fixed Hasher payload plus thin Box slot
projection under that count before root creation; each writer adds one
allocation slot. These logical costs are separate from encoded snapshot and
recovery-read bytes and exclude allocator overhead and RSS. Legacy bounded
writers retain no prefix tracker and allocate no Hasher heap; their existing
value-size charges use their actual private carrier layout. This layout change
does not install generation-profile retention or imply native stack or lint
qualification before the exact candidate runs under the ordinary limits.

An entered write, failed physical sync or uncertain metadata publication latches
that manager unavailable. A subsequent success cannot hide the uncertainty.
Append success, including cached producer success, and an otherwise empty sync
barrier check that same installed owner before returning a successful result.
An existing `.pending` candidate refuses reopening rather than silently
discarding or repairing it; this initial unit does not expose an automatic
unknown-publication reconciliation operation. Interrupted initialization can
also require explicit operator recovery and cannot be relabeled as a new
generation over existing storage.

## Retention-enabled profile

On Linux and Android, `StreamEngine::initialize_native_generation_with_retention`
and `StreamEngine::reopen_native_generation_with_retention` explicitly install
bounded retention for local RF1. They use `NativeRetentionConfig` and accept
the existing optional retention guard and durable sink. As with the original
native constructors, the composing caller explicitly resumes an installed
sink. The original constructors use SSG1 and still refuse truncation.
SSG2 directories require the retention-enabled opener. Pack and journal
formats are shared with SSG1. SSG1 promotion and the owned, replica and object
tier retention routes remain outside this profile.

Resuming an installed durable sink replays the retained data and advances the
sink checkpoint. Physical retirement enters through `truncate_partition` with
the same generation owner. The two operations have separate completion points.

The SSG2 generation snapshot adds a per-shard next-pack sequence and can
record one pending removal. A new active pack is recorded as created after
its actual parent directory sync and before its first append. An unused,
absent planned suffix can complete its existing reservation on a live shard.
A present unsettled planned pack or missing kept pack refuses reopening.
The newest created pack for each shard remains a live anchor.

`truncate_partition` applies the installed sink checkpoint and guard before
parking the physical shard workers. The original coordinator then checks the
stable boundary, batch and atomic-group boundaries, and unresolved tails.
If an append is still in flight at the requested stable end, the coordinator
returns `EngineError::OperationBusy` before writing a checkpoint. The caller
can defer that partition until a later maintenance pass. A pending atomic
decision, an invalid boundary or an uncertain write remains a hard failure.
The actual journal writer force-syncs its SSJ3 checkpoint and settles the
original prefix before returning. A same-floor request can reuse an existing
checkpoint. A mixed pack stays until the actual checkpoint for every
partition in that pack covers its original records.

Each affected worker keeps the original store and queue charge while
preparing exact physical frames and waiting for the actual checkpoint. If
all rows in an active pack can be removed, its worker first installs a newer
active pack. The generation next publishes the removal intent with the actual
coordinator prefix, exact checkpoint facts, and selected original sealed file
keys, identities, lengths, and digests. A worker then renames the original
pack to an unoccupied name on its held directory, synchronizes that directory,
removes the native indexes, unlinks the exact retired file, and synchronizes
the directory again. Only the final metadata publication releases the file's
retained obligation. File and index slots, aggregate metadata, the coordinator
scan, and synchronous native reads each use finite admitted bounds.

Reopen verifies the complete retained layout and original prefixes before
repair. It validates all recorded removals and the genuine checkpoint records
before touching any selected file. A selected file can remain live, be present
under its retirement name, or already be absent after its authorized unlink.
The opener synchronizes the actual parent even in the last case before clearing
the obligation. Both names or an unrelated name, file identity, or prefix
refuse. The normal native scanner starts only after the recorded retirement
settles. An unresolved metadata publication candidate requires explicit
recovery even when a previous unlink already completed.

A failure after a checkpoint enters wraps `NativeRetentionFailure` in the
existing engine storage error. It retains the original cause and whether the
coordinator confirmed progress. Appends, data reads, floor queries, and
original receipts refuse when settlement is uncertain. Reopen requires
the same expected generation. A successfully reopened retained checkpoint
preserves the original batch, offset and placement sequence even if all its
old packs were reclaimed. This contract covers native storage and does not
constitute SDK adoption or S3 qualification.

The scheme assumes cooperating native writers and filesystem `sync` semantics.
It detects selective loss relative to independently retained expectations and
the committed native prefix ledger. Coherent rollback of all data, ledger and
external expectation cannot be detected without another independent authority.
An intentional restore must establish its expected state or explicitly create
a fresh generation; do not silently preserve an old source incarnation.

## Regression scope

The source fixtures use actual SSE8/SSJ3 files, the real engine/worker queues,
ordinary durable coordinator calls and real reopen/fetch. They cover retained
acknowledgements across rotation, selective deletion/reset/truncation/corruption,
control-file loss, whole-directory replacement, identity mismatch, unknown packs,
pre-entry group capacity refusal, metadata-publication uncertainty and refusal
of uninstalled retention. Component fixtures separately exercise strict snapshot
parsing, checked bounds, real same-parent replacement and sticky conflicts.
They are not a power-loss emulator or a claim of backend/SDK qualification.
