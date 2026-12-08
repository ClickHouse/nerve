---
name: CI Improver
description: >
  Make CI faster, cheaper or more stable: measure first, then caches,
  shards, skips, runners; triage and fix flaky tests and failed jobs;
  never weaken tests. Examples use GitHub Actions.
version: 1.0.0
---

# CI improver

A slow or red CI costs time on every push, for every person. Measure first,
change one thing in each pull request, and prove each change with numbers
from real runs. Do not buy speed with less testing.

## Rules

- Do not delete, skip or weaken a test, and do not turn off a check (race
  detector, coverage, a linter), unless the person decides it. Give the cost
  in numbers when you ask. See "Speed without less testing".
- The default branch always runs everything. Pull requests may skip work or
  reuse results, because the next push to the default branch catches what
  they missed.
- CI configuration is shared by the whole team. Give ranked options with
  numbers, and let the person choose before you change workflows, runners,
  caches or rulesets. Make one pull request for each option, so that each
  one can be measured and reverted alone.
- Do not delete caches, cancel or re-run the runs of other people, or change
  repository settings without the person's word.
- Never wait in a loop without a limit (see "Wait for a run").

Keep run data, logs and notes in `~/.local/share/ci-improver/<repo>-<YYYY-MM-DD>/`,
not in the repo or the workspace.

## Speed without less testing

A faster CI that tests less is not an improvement: the bugs that it does not
find cost more later. Weakening is often hard to see in a diff, so look for
it in your own change.

These count as weakening. Each one needs the person's decision:

- A test deleted or skipped, or two tests merged into one with fewer checks.
- A looser assertion: a wider tolerance, a check removed, "is true" or "is
  not empty" for an exact value, an error matched by type only when the
  message was part of the test.
- A fake in place of the real dependency that the test exists to check (a
  real database, a real browser, a real subprocess).
- A check turned off: race detector, coverage, a linter, a type check, a
  platform or a version in the matrix.
- Fewer repetitions or less test data, when the amount is part of what the
  test checks (a limit, a page size, a concurrency bound).
- A retry that turns a failure into a pass, or a quarantine with no owner
  and no end date.
- A test that runs on no branch at all after the change: a skip on pull
  requests is allowed only when the default branch still runs it.

These keep what is tested, so they are allowed:

- A cheaper setup with the same assertions: a copied template database
  instead of migrations, a document built once instead of in each test.
- Less test data with the limit lowered with it, so that the test still
  crosses the same limit: for example 50 items against a limit of 20, in
  place of 1,000 items against a limit of 100. This is allowed when the
  limit is a setting and the test does not check its default value.
- A wait for a condition instead of a fixed sleep.
- A lower work factor for password hashes (bcrypt, scrypt, Argon2) in the
  tests that do not check the cost or the time of a login.
- The same tests in other shards, jobs or runners.
- A result reused when none of its inputs changed, with the default branch
  running everything.
- A longer timeout, when the work under test is the same.

Prove it in each pull request. List the tests of the full suite before and
after the change (`go test -list '.*' ./...`, `pytest --collect-only -q`,
`npx vitest list`, `npx playwright test --list`), and compare the coverage of
the default branch. The counts must be equal, or the pull request body must
say which test was added or removed and why. When you change a test's setup,
break the product on purpose once and check that the test still fails.

## Step 1: measure

Take the last 20 to 30 successful runs of each workflow, on the default
branch and on pull requests. One run is not a measurement: the load on the
runner changes the time of the same job a lot.

```bash
R=<owner>/<repo>; W=<workflow file, e.g. ci.yml>
gh run list -R "$R" --workflow "$W" --status success --limit 30 \
  --json databaseId,event,headBranch,createdAt,updatedAt > "runs-$W.json"
# Jobs of one run: queue time = started_at - created_at, job time = completed_at - started_at
gh api "repos/$R/actions/runs/<run id>/jobs?per_page=100" > "jobs-<run id>.json"
# Slowest steps of one run
gh api "repos/$R/actions/runs/<run id>/jobs?per_page=100" --jq '.jobs[] as $j
  | $j.steps[] | select(.completed_at != null)
  | [$j.name, .name, ((.completed_at|fromdate) - (.started_at|fromdate))] | @tsv' \
  | sort -t$'\t' -k3 -nr | head -20
gh cache list -R "$R" --limit 100 --json key,sizeInBytes,ref,lastAccessedAt
```

Compute these:

| Number | What it shows |
|---|---|
| Wall time of each workflow, median and p90 | What people wait for |
| Runner minutes for each push (sum of the job times) | What it costs |
| The job that ends last, and its slowest steps | The critical path. Only this path sets the wall time |
| Queue time of each job, by runner label | Too few runners |
| Warm and cold runs apart (`Cache restored from key` or `Cache not found` in the log) | Whether the caches work |
| Failed runs of each job, sorted by what passed next (see "Failed runs by what passed next") | Flaky tests and infrastructure failures |
| Failed runs of the last weeks, counted by cause | Which failures are tests and which are infrastructure |
| Red time of the default branch, and the mean time to green (see "Red time of the default branch") | How long a red default branch blocks merges and releases |
| Share of pushes that change no file that a job reads | What path filters can save |
| CPUs of the runner (`nproc`), and the workers a step uses (`Running 108 tests using 1 worker`) | Whether more CPUs or more jobs help |

For test time, use the times for each package or test that the tool gives:
`go test -json`, `pytest --durations=50`, a JUnit report. When a run has no
report but its log has one line for each test (`pytest -v`, `go test -v`),
the time stamps of the log lines give the time of each test with no new
run: read the log with `gh run view <run id> -R "$R" --job <job id> --log`,
and subtract the time stamps of two result lines that follow each other.

Put the test times into ranges (below 0.01 s, 0.1 s, 0.5 s, 1 s, 5 s) and
add the time in each range. When most of the time is in thousands of tests
of 0.05 to 0.5 s each, a few slow tests are not the cause. A setup step
that most tests share is the cause. Find it and measure it: wrap the
suspect calls (a database open, a password hash) in a small plugin that
adds their calls and seconds for each worker, or profile one test file and
sort by own time.

When the team wants this for the long term, store each test result of each
run in a database table: test, status, duration, commit, branch, pull
request, log link (load the JUnit or `go test -json` output of each run).
Then "failures by test over 4 weeks", "the first failing commit", flaky
rates and the test times for shards are one query each, not a pass over
logs. With the coverage of each test in the same store, a pull request can
also select the tests that cover its changed lines and repeat them.

For a large repo, split the audit. Start one background agent for each area
(workflow structure and caches, image builds, slowest test packages,
failures of the last weeks), each with the same brief and its own report
path. Each report gives numbers and a ranked list.

### Failed runs by what passed next

`gh run list` and `/actions/runs` show only the latest attempt of a run, so
a run that failed and then passed on a re-run looks green. A later attempt
is also no sign of a failure: people re-run cancelled runs, and a run that
waited for an approval (`action_required`) gets a new attempt too. Do not
count `attempt` > 1 as flaky. Read every attempt:

```bash
# Jobs of all attempts of one run, with the attempt of each job
gh api "repos/$R/actions/runs/<run id>/jobs?filter=all&per_page=100" \
  --jq '.jobs[] | [.run_attempt, .name, .conclusion] | @tsv'
# The result and the log of one earlier attempt
gh api "repos/$R/actions/runs/<run id>/attempts/<n>" --jq '{run_attempt, conclusion, updated_at}'
gh run view <run id> -R "$R" --attempt <n> --log-failed
```

A run failed when any attempt has `failure`, `timed_out` or
`startup_failure`. Sort each failed run by what passed next in the same
workflow:

| What passed next | Kind |
|---|---|
| A later attempt of the same run | Flaky test or infrastructure. A re-run tests the same commit and ref, so the code did not change |
| A later run at the same head commit | Flaky test or infrastructure, a weaker sign. On a pull request, a new run tests a new merge commit when the base moved |
| A run at a different commit | Most likely a real failure that a change fixed. This does not prove it |
| Nothing yet | Open. It counts as failed, but not yet as flaky or as real. Give the count apart |

Count `cancelled`, `skipped` and `action_required` apart: they are not a
pass and not a failure. Give each rate with its count and total (for
example "9 of 412 pull request runs"). When there are no runs, the rate is
"n/a", not 0 %.

### Red time of the default branch

A red default branch blocks merges and releases for everyone. Measure how
long it stays red, not only how often it fails.

```bash
gh run list -R "$R" --branch <default branch> --event push --created '>=<start date>' \
  --limit 1000 --json databaseId,headSha,workflowName,conclusion,attempt,createdAt,updatedAt
```

- Put the commits in push order. The `createdAt` of the first run of a
  commit is close to its push time. Also read some runs from before the
  period, so that you know the state at its start.
- Only the newest commit sets the state. A result that arrives for an older
  commit changes nothing.
- The branch turns red when a failed attempt on the newest commit ends. It
  turns green when that commit, or a later one, passes all the workflows
  that ran on it. A pending, cancelled or skipped run does not make it
  green.
- A run that failed and then passed on a re-run made the branch red from
  the end of the failed attempt to the end of the passing attempt.
- When two workflows are red at the same time, count that time once: join
  the red intervals before you add them.
- Report the red time in hours and as a share of the period, the number of
  times the branch turned red, and the mean time to green: the mean length
  of the red intervals that started and ended in the period. Give the count
  of intervals that are still open, and leave them out of the mean.

When the time to green is long but the fixes are small, the fixes usually
waited for review. Propose a revert next to each fix (see "Triage a red
run").

## Step 2: rank and propose

For each option, give the wall time saved, the runner minutes saved, the
risk, the effort, and whether it changes what is tested. Rank by measured
gain. A usual order, the largest common gain first:

1. Repair caches that miss or get evicted, and remove caches that cost more
   than they save.
2. Make slow tests fast: a database for each test, an expensive fixture that
   each test builds again, fixed sleeps, subprocess builds.
3. Remove duplicate work: one compile in several jobs, checks that a
   Dockerfile repeats.
4. Run the critical path in parallel: split serial jobs, shard by time.
5. On pull requests only: skip jobs that a change cannot affect, and reuse
   the results of the default branch.
6. Larger or more runners, after 1 to 5. When the critical path is serial
   work or setup, more CPUs do not shorten it.

When the person wants to review first, propose the plan with `plan_propose`
and wait. Then make one pull request for each option. Stack them when they
change the same files.

## Caches

How GitHub Actions caches work (GitHub docs):

- A run restores the caches of its own branch and of the default branch. A
  pull request also restores those of its base branch. A cache that a pull
  request saves belongs to `refs/pull/<n>/merge`: only later runs of the same
  pull request can restore it.
- The limit is 10 GB for each repository by default. An admin can raise it,
  and use above 10 GB costs money. Over the limit, GitHub deletes the entries
  with the oldest last access first. An entry not used for 7 days is deleted.

Thus a cache that a pull request saves helps that pull request only. It
fills the budget, and it can push out the entries of the default branch that
every pull request needs. Then every run starts cold.

Rules:

- Save only on pushes to the default branch. Restore everywhere. Use
  `actions/cache/restore` and `actions/cache/save`, with an `if:` on the save
  step.
- When you manage the caches, turn off the cache of the setup actions
  (`setup-go` `cache: false`, `setup-node` `package-manager-cache: false`,
  `setup-uv` `enable-cache: false`). They save on every run, pull requests
  too. `setup-go` has one key for all jobs, so the job that ends first saves
  it, and a slow job that compiles other packages never gets its build
  cache.
- Key: `<family>-<os>-<arch>-<hash of the inputs>-<commit>`. Restore with the
  prefix without the commit, then with the bare prefix. Give one family to
  each job that builds something different. A job that builds the same thing
  as another job restores that family and saves nothing.
- A download cache (modules, packages) on the default branch restores only
  with the exact input hash, so that old packages do not collect. Make it
  complete: download all modules before the save, not only the ones that the
  first job needed.
- A build cache grows with each save, because it carries every old entry
  forward. Before the save, delete the entries that this run did not use, or
  save only when the input hash changed. For Go: after the restore, set the
  time of every cache entry to two hours ago. The go command touches each
  entry that it uses. Delete the entries that still have the old time.
- After a save, delete the older entries of the same family (`gh cache
  delete`, in a job with `actions: write` that runs only on the default
  branch). Give that job a dry-run twin with a read-only token on pull
  requests, so that each pull request proves the selection.
- Do not let a newer push cancel a run on the default branch that saves and
  prunes (see "Concurrency").
- Workflows that publish (release images, packages) restore no cache: they
  build from the commit alone. For example, the go command does not check a
  restored module cache against `go.sum` again.
- Write the budget: the size of each family, the sum, and the peak during a
  save. Keep the peak under the limit with a margin.

A cache can cost more than it saves. Compare the save and restore time with
the time that a hit saves. A BuildKit layer cache (`cache-to: type=gha`) for
images whose build stage changes on each commit is a usual example: the
export is slow, a hit saves little, and its large entries evict the small
caches that help most.

## Image builds

- When several jobs build the same stage (a matrix of image targets), each
  job compiles the same code. Build all targets in one job on one builder,
  so that the shared stages build once. Use `docker buildx bake` instead of
  one `docker buildx build` after the other, so that BuildKit runs
  independent stages at the same time.
- Never compile under QEMU. Cross-compile on the build platform
  (`FROM --platform=$BUILDPLATFORM` with `GOOS`/`GOARCH`, or the compiler's
  own target flags). An emulated build can be many times slower, and an
  emulated `npm ci` can hang.
- Copy the dependency files (`go.mod`, `go.sum`, `package-lock.json`,
  `uv.lock`) and download the dependencies before `COPY . .`. When the whole
  tree comes first, every change builds the dependencies again.
- Use `RUN --mount=type=cache,id=<name>,target=<compiler or package cache>`.
  A layer cache does not keep cache mounts. To keep a mount between runs,
  copy it out through a build stage to a directory, save that directory with
  `actions/cache`, and copy it back in through a stage in the next run. You
  can seed a package cache mount from the job's own package cache the same
  way.
- Cache an output that seldom changes (a binary that you build from a pinned
  source) as a file, keyed on its pinned inputs, and give it to the build as
  a named context (`--build-context` or bake `contexts`) that replaces the
  stage.
- When the Dockerfile runs checks that another job already runs (lint, unit
  tests, a code generator), add a build argument whose default is the full
  build, and set it off in CI. A release build stays the same.
- Stages that run at the same time share the CPUs. On a small runner,
  parallel stages do not finish sooner when the build is CPU-bound, and a
  new stage can slow the tests beside it until they time out. Take an
  artifact that an earlier job made instead of building it again.

## Shards and parallel jobs

- More jobs lower the wall time and raise the runner minutes. Removing
  duplicate work lowers both. Report both numbers for each change.
- Make the slow package fast before you shard it. A shard of its own for a
  package that later gets fast only adds setup cost.
- Run cheap checks (lint, types, format) as their own jobs, so that they
  report first. Do not make the long jobs wait for them with `needs:`: that
  adds their time to the wall time of every green run.
- Split a job whose steps do not need each other (vet, static analysis and
  generated-code checks one after the other) into parallel jobs, or run the
  checks in parallel inside one job.
- Shard by measured time, not by count. Take the longest packages first and
  give each one to the shard with the least time. Start the longest packages
  first inside a shard too.
- Each shard pays a fixed cost: checkout, setup, cache restore, compile,
  service containers. Measure it. After some number of shards, more shards
  add runner minutes and no speed. When one package alone sets the floor,
  split it by test name inside the same job: list the tests, put the sorted
  names round-robin into N parts, and run each part with an anchored filter
  (`-run '^(A|B)$'`, `-k`, `--shard`). Shell test suites can be split the
  same way.
- Add a guard. The selection fails when a package is in two shards or in
  none, and when a shard selects nothing. Define the last shard as "all the
  rest", so a new package is never left out. The passed counts of all parts
  must add up to the count of one full run.
- Start service containers (databases) only in the shards whose tests need
  them. Set the connection variable in every shard, so that a test in the
  wrong shard fails and does not skip.
- More parallel work moves the bottleneck to shared services. A test
  database with durability on, or a database-wide lock (for example the
  advisory lock of a migration tool), makes parallel tests wait or time out.
  Turn off `fsync`, `full_page_writes` and `synchronous_commit` on a test
  PostgreSQL, and give each test its own database.
- Before you add jobs, use all CPUs of one job with the workers of the test
  runner (pytest-xdist `-n`, Jest and Vitest workers, Playwright `workers`).
  Workers do not repeat the checkout and the install.
- Measure some worker counts on the real runner: the physical cores,
  `nproc`, and twice `nproc`. On runners with hyperthreads, the default
  worker count of a test runner can be slower than half of it
  (`--maxWorkers=50%`). More workers than the fastest count add no speed and
  add failures that depend on load: on a 4-CPU runner, 4 pytest workers took
  229 s, and 8 took 225 s with one new timing failure.
- Run slow setup that the first steps do not need (for example a disk
  cleanup) in the background, and wait for it before the step that needs it.
- Print the output of each part whole, in a collapsible group, so that one
  failure is easy to find.

## Skip what a change cannot affect

- On GitHub, when `paths` or `branches` filters skip a workflow, its
  required checks stay pending and the pull request cannot merge. For
  required checks, use filters on jobs: a first job finds which areas
  changed (`git diff --name-only HEAD^1 HEAD` on the merge commit), and later
  jobs use `if:`. A skipped job satisfies a required check.
- `actions/checkout` fetches one commit by default, so `HEAD^1` is not there
  and the diff fails. Check out the first job with `fetch-depth: 2`, which
  also fetches the parents of the merge commit.
- Fail open: a job runs unless the first job says `false`. When the first
  job fails, or the workflow file changed, or the push is to the default
  branch, everything runs.
- GitHub adds `success()` to an `if:` that has no status function, so a job
  whose `needs:` job failed is skipped, and the skipped job satisfies its
  required check. A broken first job then lets a pull request merge with no
  tests. Write the condition so that it does not stop on a failed first
  job: `if: ${{ !cancelled() && needs.changes.outputs.api != 'false' }}`.
  The output is empty when the first job failed, so the job runs. When the
  job also needs other jobs, add `needs.<job>.result == 'success'` for each.
- Test both paths once: make the first job fail on a branch and check that
  the later jobs run; then open a pull request that changes one area only
  and check that the other jobs are skipped. A first job that always fails
  makes everything run, and the skip never takes effect.
- List every input that a job reads, not only code: charts, test data,
  contract files, migrations, embedded assets, Dockerfiles, the workflow file
  and its scripts. When you are not sure, run the job.
- Prove the filter: replay it over the last few hundred commits and compare
  with the files that each job reads.
- Test impact analysis (run only the tests that a change can reach) gives
  the largest gain on large suites. Tools: Bazel, `nx affected`, Jest
  `--changedSince`, pytest-testmon, and the test cache of the go command.
  Every skip must show in the log.

## Reuse results on pull requests

The default branch runs every test and saves the results. A pull request
reuses a result when nothing that the test reads has changed. Build tools
with a remote or local cache (Bazel, Gradle, Nx) do this for you. For Go:

- The go command reuses a passed test when the binary, its flags, and the
  files and environment variables that it read are the same. Do not give
  `-count=1` on pull requests. On the default branch, run
  `go clean -testcache` first, so that every test runs.
- `actions/checkout` gives every file the time of the checkout, and the go
  command compares the size and time of each file that a test opens. Set the
  time of each tracked file from its blob hash (`git ls-files -s`). Do not
  give all files one fixed time: an edit that keeps the size then hits the
  cache.
- Put the inputs that the go command cannot see (service image IDs, the
  workflow file, configuration that a container reads) in a stamp file in the
  cache. When the stamp differs, expire all results.
- With `-coverpkg`, the cache key includes the covered packages of the whole
  `go test` command, so one command for a whole shard runs the whole shard
  again on any change. Run one `go test` for each package. Compile the shared
  dependencies once first (`go list -export`).
- `GODEBUG=gocachetest=1` prints why a result was not reused.

## Test setup cost

Look for these patterns in the slowest packages:

| Pattern | Fix |
|---|---|
| Each test runs all database migrations | Migrate once into a template database whose name has the hash of the migrations, then `CREATE DATABASE <test> TEMPLATE <template>` for each test and `DROP DATABASE ... WITH (FORCE)` after it. For SQLite, migrate one file for each test process and copy it for each new database. A migration that makes a random value (an instance ID, a key) gives every copy the same value: give each copy a new one, the way the product changes it |
| Password hashes at the production cost (bcrypt cost 12 takes about 0.25 s for each hash and each check) | Use the lowest work factor that the library accepts. Change the values that depend on it at the same time (a decoy hash, a timing budget), and the library default too (`gensalt()` with no argument). Keep the production cost in the tests that check the cost or the login time |
| An expensive document or fixture is built in every constructor | Build it once, when it is first used |
| A test builds and runs another program as a subprocess | Call the code in the test process, or read the committed output that another job checks |
| Fixed sleeps (`time.Sleep`, `setTimeout`) | Wait for the condition, with a deadline |
| A production timeout in a test (a long failure window) | Make the timeout a parameter |
| A large test file written with a plain copy | Keep sparse files sparse (`SEEK_DATA`, `SEEK_HOLE`) |
| Test database with full durability | `fsync=off`, `synchronous_commit=off`, `full_page_writes=off`, data on tmpfs |

Do not turn off the race detector or coverage to save time without the
person's word. They cost compile time, and they find real bugs.

## Runners

- Check the CPU count with `nproc` in a step. GitHub's standard Linux runner
  has given 2 CPUs to private repos and 4 to public repos. On a small runner,
  more jobs in parallel help a CPU-bound job more than a new structure inside
  one job.
- Larger runners help only steps that use all cores. Single-thread steps can
  get slower on server CPUs, and serial work or setup does not get shorter.
  Find the critical path first.
- The price for each minute grows about with the cores. A CPU-bound job on
  twice the cores costs about the same. A job that waits (network, sleeps,
  one test worker) costs more and is not faster.
- Put the runner label in a repository variable:
  `runs-on: ${{ vars.CI_RUNNER || 'ubuntu-latest' }}`. An admin can then
  switch to another runner, and back, with no pull request. It is also the
  fallback when a pool fails.
- Self-hosted runners: measure the queue time for each runner label. A busy
  or scaled-down pool can cost more time than any change saves. A burst of
  pull requests (a dependency bot, a restack of a stack) fills a pool, so
  cancel superseded pull request runs.
- An ephemeral runner downloads the actions again for each job. Keep small
  jobs that build nothing on the runner with the shortest startup.
- After a runner change, cache entries can stop matching (another home
  directory or architecture): clear them, or put the runner type in the key.
  Expect new flaky tests: a new runner is a new load.
- Self-hosted runners save money only at high volume (a common rule: above
  about 20,000 minutes a month), with scaling to zero when nobody pushes, and
  when a team owns them.
- Read what each install step downloads. `npx playwright install --with-deps`
  runs `apt-get`, which is slow on a slow mirror. When the runner image
  already has the libraries, `npx playwright install --only-shell chromium`
  without `--with-deps` is enough.
- A hosted runner has little free disk, and race and coverage builds can
  fill it. Removing unused preinstalled tools frees space.

## Downloads, tools and timeouts

- Retry downloads with backoff (`go mod download`, `npm ci`), and let Go fall
  back on any proxy error: `GOPROXY=https://proxy.golang.org|direct` (the `|`
  falls back on every error, the `,` only on 404 and 410).
- A tool pinned in a script (`go run tool@version`, a version in a Makefile)
  is invisible to dependency bots. It can break on a toolchain update: bump
  them together.
- A vulnerability scan reads a database that changes. It can turn CI red
  with no code change. Keep it in its own job, and keep toolchain updates
  fast.
- Set explicit timeouts. `go test` stops at 10 minutes by default, and race
  plus coverage runs are several times slower. Give each job
  `timeout-minutes`. Tests that run inside an image build share the CPU with
  the compile, so a default per-test timeout (5 s in Vitest) can fail a
  healthy test there.
- Set the test runner's own timeout below the job's `timeout-minutes`. The
  job timeout only cancels the step, and the log shows no cause. `go test
  -timeout` panics with the stack of every goroutine, and pytest's
  `faulthandler_timeout` dumps the stacks of all threads, so a hang has a
  cause in the log.

## Concurrency

```yaml
concurrency:
  group: ${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' }}
```

- Cancel superseded pull request runs. Do not cancel runs on the default
  branch: they save caches and give the baseline.
- By default, a group keeps one pending run. A new run cancels the older
  pending run, also without `cancel-in-progress`. With a group that has no
  ref in its name, a burst of pushes to many branches leaves most branches
  with no run. Start those by hand (`gh workflow run <workflow> --ref
  <branch>`), or use `queue: max` (up to 100 pending runs; not allowed with
  `cancel-in-progress: true`).
- Because pending runs are replaced, a push to the default branch can have
  no run. A job that compares with the previous push (`github.event.before`)
  then misses changes. Compare with the last successful run instead.
- A group without cancel is a lock: use one for live tests that share one
  external account, and for publishes that must run in order.

## Flaky tests

Most flaky tests come from async ordering and time. Shared state (ports,
databases, disk) and UI render timing come next. Some are real product bugs.
A flaky shard also costs more than its own re-run: it uploads no coverage,
so a coverage check can report a low number, and a failed release build
publishes nothing.

### Triage a red run

| Kind | Sign | Action |
|---|---|---|
| Real failure | Fails on every attempt with the same message | Fix the code or the test. A test that always fails is not flaky |
| Crash | Segmentation fault, sanitizer report, abort | A real failure until its cause is known, never infrastructure |
| New failure on the default branch | Fails at a merge commit and passes at its first parent | Find the merge that brought it. Propose a revert next to any fix, so that the default branch is green while the fix is in review |
| Change in the base | Starts after a rebase or a restack: the new base has a change that the test meets | Fix it in the lowest pull request that has the new base |
| Flaky test | Passes on a re-run, also fails on the default branch, at a low rate | The steps below |
| Lost runner, exit code 137 | The runner stopped answering, or the process was killed | Often the job itself: GitHub's lost-runner message says that a workflow that starves the runner for CPU or memory can cause it. Check the job's memory before you count it as infrastructure |
| Infrastructure | Queue timeout, package mirror, rate limit, an external API in a live test | Re-run, and count it by cause. Do not change the test |
| Gate | The run waits for a person's approval (`action_required`), or a ruleset requires a check that does not run | A person must act |
| No checks at all | A merge of the PR below retargeted a stacked PR, and GitHub sent no push event | Push an empty commit to the branch |

Find every occurrence before you fix one. List the failed runs of the last 2
to 4 weeks, read the failed job logs, and count by test (for example "12 of
77 runs, 2 of them on the default branch"). Include the failed attempts of
runs that passed on a re-run (see "Failed runs by what passed next"). `gh run view <run> --log-failed`
prints nothing while other jobs of the run still run: wait for the run to
end, then read the failed job with `gh run view --job <job id> --log`. A
test runner that retries on CI (Playwright `retries`) shows a flaky test as
"flaky" in a green run. Count those too.

Reproduce at the commit that CI tested. On a pull request, that is the merge
commit (`GITHUB_SHA` of the run), not the head of the branch.

### Reproduce

A flake that you cannot reproduce is a guess. The CI runner is slow and
busy, so make your machine slow and busy. Repetition alone on an idle machine
often shows nothing.

- CPU load: one busy loop for each core, started in the same shell call as
  the test, and killed by PID at the end. A loop that stays slows every later
  command.
  ```bash
  for i in $(seq "$(nproc)"); do (while :; do :; done) & done; LOAD=$(jobs -p)
  go test -race -cpu=1,2 -count=200 -run '^TestName$' ./pkg/... ; kill $LOAD
  ```
  Or use fewer CPUs: `taskset -c 0 <test command>`.
- Use the flags of CI (race detector, coverage) and vary the CPU count
  (`-cpu=1,2,8`).
- Match the runner's memory, not only its CPUs: `docker run --memory 7g ...`
  or `systemd-run --user --scope -p MemoryMax=7G <command>`. A test that
  passes on a large machine can be killed on the runner, and the limit
  keeps a runaway reproduction from freezing a shared machine.
- Repeat: Go `-count=200`, Vitest `--repeats 100`, Playwright
  `--repeat-each 10 --retries=0`, pytest in a loop.
- Force the window. When you know where the race is, add a temporary delay
  there: a sleep at the suspected point, a transport that delays one stream,
  a busy wait after zero-delay timers. The test must then fail every time
  with the CI message, and pass every time after the fix. This proves the
  cause, not only a lower rate. Do not commit the delay.
- Write down each command and the counts (for example "171 of 200 fail
  before, 0 of 200 after").
- The cause in a bug report can be wrong, and its command can fail to
  reproduce. Check both.

### Causes and fixes

| Cause | Sign | Fix |
|---|---|---|
| A fake finishes background work at once | The state between start and end is never there, or is there only sometimes | Give the fake a gate (a channel, a promise) that the test opens after it checks that state |
| The test waits for an early signal, not the effect it asserts | A reply arrived, but the counter, the log record or the metric is not there yet | Wait for the effect itself. Check the length of a list before you read an item |
| The test sets up a fake after the system starts | The first call wins the race against the setup | Set up the fake before the start |
| The test checks through a different view than the code reads (the API against a cache) | The test sees the change, the code under test does not yet | Wait through the view that the code under test reads |
| A fixed sleep or a timer in a fake | Fails on a loaded runner ("after 3 dials") | Change the fake on the Nth event, not after a time |
| Real clock, or a stopwatch started after the action | Fails under load; a measured time is shorter than the real one | Inject a clock, or `testing/synctest`; in browser tests, the page clock. Start the stopwatch before the action |
| A timeout under test that also limits setup | "deadline exceeded" on a slow runner | Make the timeout longer than all the work it limits |
| Two timeouts with the same value on one call (an outer deadline and the client's own timeout) | The error type or message changes under load | Map both to the same error, or give the inner timeout more time than the outer one |
| Background work runs during shutdown (a short export interval) | `unexpected EOF`, a request body that is cut | A long interval, so that only the explicit flush runs |
| Work still runs after stop | A count is one higher after stop | Stop waits until the work in flight ends |
| The test writes the fake's state without the fake's lock | `race detected during execution of test` | Change the fake's state only through its locked methods |
| A pause flag in a fake | Work that passed the check before the pause still runs | The pause takes the lock that the work holds |
| An overlap asserted with a time window | "3 ran at once, want 4" | A barrier: hold each call until N run, with a deadline |
| Records of parallel requests asserted in order | The order changes | Assert the set, not the order |
| A search in log text | A number is also in a timestamp | Parse the records and compare fields. A search string must not look like a number |
| A closed free port used as "no server here" | Another test gets the same port | A socket that is bound but not listening refuses every connection and keeps the port |
| Server state shared between tests (database-wide locks, `LISTEN` sessions) | The session of another test ends or blocks | A database, a session name (`application_name`) or a lock for each test |
| Map iteration order | Fails about half the time | Set the state that the test needs after the loop |
| The test reads live repo data (a version pin) | Fails when the pin moves | Pin the test to its fixtures |
| React 19 runs passive effects in a later task than the render | `findBy…` passes, and the next check reads a value that an effect sets | `waitFor` the effect's result. Do not copy props into state in a mount effect: typed input can get lost |
| A long UI test with many steps on a starved runner | Times out, and its last steps break the next test | One action for each test, or mark it slow. Use the page clock instead of real waits |
| Screenshot baselines made on another machine | Small pixel differences in text | Make and compare the baselines in the same pinned container image as CI |

### After the fix

- Fix the test, unless the product breaks its own contract. Some flaky tests
  find real bugs: a cleanup in the wrong order, a shutdown reported as a
  failure, a form that loses early input, a lost update.
- Break the product on purpose and check that the fixed test fails. Then
  restore it.
- For a bug fix, CI can do this check: a pull request job runs the new or
  changed tests on the base commit, and passes only when they fail there. A
  base run that crashed or did not end shows nothing about the test: report
  it as inconclusive, not as a pass. A check that is inverted in this way
  fails open easily.
- The same cause comes back in other packages weeks later. Search the other
  tests for the same shape and fix them in the same pull request, or list
  them. A temporary harness mode can find all of them in one run (for
  example, the fake waits for each background job, or delays each watch).
- In the pull request body, give links to the failed runs, the message, the
  cause, the command that reproduces it, and the counts before and after.
- Do not add retries to hide a flaky test. When the fix must wait, ask the
  person to move the test to a job that does not block, with an owner and an
  end date (`task_create` with a deadline).

### Stop new flaky tests before the merge

- A pull request job that runs each new or changed test many times (for
  example 50), in parallel, with new random settings each time, under a
  time limit. A failure there comes from the pull request. It is not noise:
  fix it before the merge.
- Random test order (`go test -shuffle=on`, `pytest-randomly`) and random
  settings find tests that depend on other tests or on a default value.
  Print the seed and the values in the failure message, so that the failure
  can run again with the same values. When one test cannot take a value,
  limit that one value for that test, not all randomness. A limit that the
  runner does not read is only a comment: check in the log the value that
  the test ran with.

## Check a CI change

- Run `actionlint` on the workflows and `shellcheck` on their scripts, and
  `zizmor` when the repo uses it. Follow the repo's rules for actions: pinned
  by full commit SHA with a version comment, the least `permissions`,
  `persist-credentials: false` on checkout.
- Keep privileged steps (upload tokens, `id-token: write`, `actions: write`)
  in small jobs that run no dependency code. Pass them files as artifacts.
- A new job name is a new check name. When a ruleset or a branch protection
  requires the old name, merges block. Read `gh api repos/$R/rulesets` before
  you rename or split jobs.
- A workflow with `on: pull_request: branches: [main]` does not run for a
  pull request that is stacked on another branch.
- Measure the options on the real runner before the pull request. On a
  branch, give the workflow a matrix of the variants (for example 1 worker,
  N workers and 2N workers), and start it with `gh workflow run <file> --ref
  <branch>`. This works only when the workflow on the default branch has
  `workflow_dispatch`. The run uses the workflow file of the branch. Print
  `nproc` and `lscpu` in each job: the jobs of one run can get different CPU
  models. Delete the branch after the measurement, with the person's word.
- A new cache family is empty until the default branch saves it, so the
  pull request's own runs are cold. Report cold and warm times apart, and
  measure warm times after the merge.
- Compare the median of several runs with the baseline of Step 1, not one
  run. A gain on the pull request's own runs can disappear on the default
  branch.
- Compare the test count and the coverage with the baseline (see "Speed
  without less testing").
- After the merge, check the first runs on the default branch, `gh cache
  list` (entries only on the default branch, sizes in the budget) and the
  times. Write the result in the task.

## Wait for a run

- In a chat, wait in the background with `timeout 30m gh pr checks <pr>
  --watch --fail-fast`, or `gh run watch <run> --exit-status`. The session
  gets the result when the command ends.
- In a scheduled run, wait in the foreground, in one call with a `timeout`
  below the time limit of a tool call. A background task that is still
  running when a scheduled run ends is dropped, and nobody reads its result.
  When the run takes longer, end with a note in the task (pull request, run
  ID, what to check next), and check it in the next run.
- `gh pr checks` exits 1 with no output and `no checks reported` when no run
  is attached yet. That is not "pending".
- `gh run list --branch <branch> --json status,conclusion` shows
  `action_required` when a person must approve the run. It never ends alone:
  stop and tell the person.

## Report

- Give a table of before and after: wall time (median and p90) of each
  workflow, runner minutes for each push, queue time, cold and warm. In the
  web chat, add a chart (see diagrams-and-charts).
- For a change that makes CI more stable, compare the failed runs by what
  passed next, the red time and the mean time to green with Step 1.
- Say what you did not measure, and which numbers are estimates.
- A weekly check (median times, queue times, failed runs by what passed
  next, red time of the default branch, flaky tests, cache size) is a good
  scheduled job. Offer it.
