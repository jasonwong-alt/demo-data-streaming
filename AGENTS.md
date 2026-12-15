# AGENTS.md

Guidance for coding agents (and people) working in this repository.

## Current work: Antithesis properties for the hegel driver

- **Spec:** `docs/properties-v1.md` lists every property with its ID
  (S1, S1k, S2, … B4, L1–L4), tier, type and the code path that puts it at risk.
  §6 records the decisions already made. Don't reopen them without asking.
- **Code:** `antithesis/streaming/driver/` (Rust, hegel).
  - `src/main.rs`: the driver, its model, and the checks.
  - `src/kafka.rs`: audit consumer, admin client and group observer.
- **Branch:** all work goes on `docs/properties-v1`, pushed to
  `origin/docs/properties-v1`. **Don't open a pull request and don't merge to
  `main`** in this exercise.

## Workflow: one property per increment

Build and develop **one property at a time**. Each increment is small enough
to review on its own (as a diff or a commit), even though no PR is opened.

For each property:

1. **Pick one ID** from `docs/properties-v1.md`. Its exploration assertions
   from §4 (the "Leads to" column) can go in the same increment. Shared
   plumbing that the property needs first (for example the audit consumer) is
   its own increment, before the property.
2. **Change only what that property needs:** the check, where it's called
   (anytime rule and/or `eventually()`), and any model state it reads.
   Don't refactor unrelated code in the same increment.
3. **Format, lint and build.** All four must pass before committing:

   ```sh
   cd antithesis/streaming/driver
   cargo fmt                       # then `cargo fmt --check` must print nothing
   cargo clippy --all-targets      # no new warnings
   cargo build                     # no new warnings
   cd .. && docker build -f driver/Dockerfile -t streaming-driver:dev .
   ```

   Fix clippy warnings in the code you touched. Don't silence them with
   `#[allow(...)]` unless the commit message says why. Don't mix a reformat
   or clippy cleanup of unrelated code into a property's commit. Make it a
   separate commit.

4. **Update the docs in the same increment:**
   - the property's row in the table in `antithesis/README.md` (under Properties);
   - `docs/properties-v1.md`, only if the implementation differs from the
     spec (record it under §6 "Implementation choices").
5. **Commit** with the property ID first, one property per commit:

   ```
   S3a: no exactly-once record is lost

   <what the check does, where it runs (anytime / eventually), and any trap
   from the spec it handles>
   ```

6. **Push** to `origin/docs/properties-v1`.

Use the assertion message exactly as written in the spec: the Antithesis
report and §8 (known findings) are matched on that text.

## Rules that come from the spec

- **Driver first.** Every check runs in the driver (tier T1). Don't add
  Antithesis SDK calls to the producer or consumer (`workload/`) unless the
  spec says T1 and T2 failed in a run.
- **The driver's model is ground truth.** The state-tracker's `produced_*` and
  `consumed_*` columns are what the SUT *claims*; check them against the
  model, Kafka and DynamoDB.
- **Keep the known bugs** in the SUT (Q2). They are demo material, and §8 uses
  them to check that the driver finds bugs.
- **Never over-ask the consumer.** A consume request for more records than
  exist blocks it forever, and that would be the driver's fault.

## Build environment

- Rust via rustup (`~/.cargo/bin`), with the `rustfmt` and `clippy`
  components (`rustup component add rustfmt clippy`). `rdkafka` builds librdkafka from source, so
  `cmake` must be installed. The Dockerfile installs it for the image build.
- `antithesis/streaming/driver/target/` is gitignored.
- Two `dead_code` warnings on `Outcome::Failed` / `Outcome::Unknown`
  in `main.rs` were there before this work (reported by both `cargo build`
  and `cargo clippy`). Don't count them as new. Clippy reports nothing else.
