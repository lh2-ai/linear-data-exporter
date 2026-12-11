# Linear data exporter

Exports everything a Linear workspace's API exposes to S3: issues with their full change history,
comments, attachments, projects, initiatives, documents, cycles, releases, customers, views, users,
teams, settings, and the files uploaded to Linear. It runs in Docker and resumes by itself after a crash.

- **Raw:** every API response is saved exactly as Linear returned it, one JSON file per page.
- **Complete:** the queries are built from Linear's own schema at start-up, asking for every field
  of every type. A field Linear adds later is picked up without a code change.
- **Read-only:** it sends queries only, never a change to Linear.
- **Files** (images and attachments on `uploads.linear.app`) are streamed straight into S3, in 8 MB parts.

[`APPROACH.md`](APPROACH.md) explains the design and why. This README is how to run it.

## What it exports

| Step | What | Linear query |
|---|---|---|
| `org` | Workspace settings, plan, the key owner, rate-limit status | `organization`, `viewer`, `rateLimitStatus`, `userSettings` |
| `users` | Members and guests (disabled too), external users (Slack/Intercom requesters), invites | `users`, `externalUsers`, `organizationInvites` |
| `teams` | Teams and their settings, who is in which team | `teams`, `teamMemberships` |
| `workflow` | Statuses, labels, templates, priority names | `workflowStates`, `issueLabels`, `templates`, `issuePriorityValues` |
| `issues` | Every issue, archived and trashed too, with description, rich-text state and reactions | `issues` |
| `issue_relations` | Blocks / related / duplicate links | `issueRelations` |
| `comments` | All comments and replies, with reactions | `comments` |
| `attachments` | Attachment records (linked PRs, Slack threads, uploaded files, ...) | `attachments` |
| `cycles` | Cycles | `cycles` |
| `projects` | Projects, labels, milestones, status updates, statuses, relations | `projects`, `projectLabels`, `projectMilestones`, `projectUpdates`, `projectStatuses`, `projectRelations` |
| `initiatives` | Initiatives, updates, links to projects, relations, labels | `initiatives`, `initiativeUpdates`, `initiativeToProjects`, `initiativeRelations`, `initiativeLabels` |
| `documents` | Docs, with their markdown content | `documents` |
| `releases` | Releases, pipelines, stages, notes, issues in each release | `releases`, `releasePipelines`, `releaseStages`, `releaseNotes`, `issueToReleases` |
| `customers` | Customers, customer requests, tiers, statuses | `customers`, `customerNeeds`, `customerTiers`, `customerStatuses` |
| `views` | Shared views, the key owner's favorites, pinned resources | `customViews`, `favorites`, `workspacePinnedResources`, `workspaceResourceSections`, `teamPinnedResources`, `teamResourceSections` |
| `integrations` | Connected integrations, templates, Jira projects, email intake, OAuth apps | `integrations`, `integrationTemplates`, `archivedIntegrations`, `jiraProjects`, `emailIntakeAddresses`, `oauthApplications` |
| `webhooks` | Webhooks (admin). The signing secret is left out on purpose. | `webhooks` |
| `ai_agents` | Agent sessions, activities, skills | `agentSessions`, `agentActivities`, `agentSkills` |
| `emojis` | Custom emoji | `emojis` |
| `misc` | On-call schedules, triage rotation, SLA settings per team | `timeSchedules`, `triageResponsibilities`, `slaConfigurations` |
| `admin` | Quotas, usage alerts, sign-in sessions (admin) | `quotas`, `usageAlerts`, `authenticationSessions`, `userSessions` |
| `audit_log` | Audit log: Enterprise only, last 90 days, owner only | `auditEntries`, `auditEntryTypes` |
| `nested` | Lists that only exist inside a parent: every issue's **change history**, **time in each status** and subscribers; project history, members, teams, links, attachments; initiative history and links; document subscribers; team Git automation and workflows; release history and links; issues left open when a cycle closed | `Issue.history`, `Issue.stateHistory`, `Issue.subscribers`, `Project.*`, ... |
| `files` | The bytes of every file on `uploads.linear.app` mentioned anywhere in the saved data | HTTP GET |
| `catch_up` | Everything created or changed while the export ran, and on later runs, since the last run | each list again, `filter: {updatedAt: {gt: ...}}` |
| `upload` | Final check that every local file is in S3 | |

A step that the key may not read, or that the workspace's plan lacks, is skipped with the reason in
the log (`SKIPPED_NO_ACCESS`, `SKIPPED_NOT_ON_PLAN`). The rest carries on.

### Not available from the API: ask for these by hand

| What | Why | Where to get it |
|---|---|---|
| Private teams the key's user is not in | The API returns only what its user can see | Add that user to every private team before the run (`--check` lists the teams it sees) |
| Other people's notifications, drafts, private views, favorites | Per-user data | Not exportable centrally |
| Audit log older than 90 days, or on non-Enterprise plans | Linear keeps 90 days, Enterprise only | Not recoverable. For the future: Settings → Audit log → Stream logs. |
| Old text of edited descriptions, comments, docs | History records *that* text changed, and who did it, not the old text | Not recoverable |
| Deleted issues (emptied from trash) | Gone | Not recoverable |
| What's behind integration links (GitHub PRs, Slack threads, Figma) | Linear keeps the link and some metadata only | Export from those tools |
| Invoices, payments, seat history | Not in the API | Owner: Settings → Billing |
| Full SSO/SAML, SCIM, IP-restriction setup | Only some flags are in the API | Owner: screenshots of Settings → Security |
| Integration credentials | Not in the API | Re-connect on the new side |
| Insights charts | Calculated, not stored | Rebuild from issues + history, or screenshot |

Cross-check: an admin can run Linear's own CSV export (Settings → Administration → Import/Export →
Export data, include private teams; Linear emails a link valid 12 hours) and compare issue counts.

## Setup

### 1. Get the code

```bash
git clone https://github.com/lh2-ai/linear-data-exporter.git
```
```bash
cd linear-data-exporter
```

Docker is the normal way to run it. Without Docker, Python 3.9+ and `pip3 install --user -r requirements.txt` work too.

On a fresh EC2 instance (Amazon Linux 2023): `sudo dnf install -y docker git tmux && sudo systemctl enable --now docker && sudo usermod -aG docker ec2-user`, log out and in, then install the Compose plugin ([docs](https://docs.docker.com/compose/install/linux/)).

### 2. Create the Linear API key

The export contains exactly what the key's user can see, so the choice of user matters:

- Use a **workspace Owner** (or Admin) who is a **member of every team, private teams included**.
  Only an Owner can read the audit log on Enterprise.
- Every key of that user shares one rate limit. Don't run other API scripts as that user during the export.

Steps:

1. If the user is not an Admin, an Admin first turns on **Settings → Administration → API → Member API keys**.
2. The user opens **Settings → Account → Security & access** (`https://linear.app/settings/account/security`) → **Personal API keys → New key**.
3. Name: `data-export`. Permissions: **Read** only. Team access: **all teams**.
4. Copy the key (`lin_api_...`). Linear shows it once.
5. Revoke the key when the export is finished.

If `webhooks`, `admin` or `audit_log` report `SKIPPED_NO_ACCESS` with a Read-only key, you can make a
second key with Admin permission for those steps only (`--steps webhooks,admin,audit_log`), or accept
the gap. Never give the key Write.

### 3. Fill in `.env`

```bash
cp .env.example .env && chmod 600 .env
```

| Variable | What |
|---|---|
| `LINEAR_API_KEY` | The key from step 2, alone (no `Bearer`) |
| `S3_URI` | `s3://bucket`, `s3://bucket/folder`, or an access point ARN with an optional folder. Everything goes into a **`linear/`** folder inside it. |

### 4. Give the machine S3 access

Same as the [FreJun exporter, README step 3](https://github.com/lh2-ai/FreJun-data-exporter#3-give-the-machine-s3-access) (full IAM policies there): an **IAM role** on the EC2 instance with
`s3:PutObject`, `s3:AbortMultipartUpload`, `s3:ListBucket`, `s3:DeleteObject` on the bucket or
access point (+ `kms:GenerateDataKey` for SSE-KMS). Name the role e.g. `linear-exporter`. Check it with:

```bash
aws sts get-caller-identity
```
```bash
echo ok > /tmp/s3-test.txt && aws s3 cp /tmp/s3-test.txt "<your S3_URI>/_s3-test.txt"
```

**Docker on EC2:** the container reaches the role through the instance metadata service, which
needs a hop limit of 2. Many instances still have 1; check with `aws ec2 describe-instances` or
just set it:

```bash
aws ec2 modify-instance-metadata-options --instance-id <id> --http-put-response-hop-limit 2 --http-endpoint enabled
```

Without a role (a laptop): put `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_DEFAULT_REGION` in `.env`.

### 5. Check the key

```bash
docker compose run --rm exporter --check
```

It prints who the key belongs to and their role, the real rate limits (they show the plan), the
teams the key can see with their issue counts, a rough time estimate, and any list in Linear's API
that no step covers. Nothing is saved.

### 6. Trial run, without uploading

```bash
docker compose run --rm exporter --local-only --max-pages 2
```

Two pages of every list into `./export-data`. Look at the log in `export-data/logs/` and at
`export-data/summary.json`. Then delete `export-data/` (the trial does not mark lists finished, but a
clean start is simpler).

### 7. Full run

```bash
docker compose up -d
```
```bash
docker compose logs -f
```

It runs in the background; closing the terminal or SSH session does not stop it. `Ctrl+C` on
`logs -f` only stops watching.

Without Docker: `tmux new -s linear`, then `python3 linear_data_exporter.py`, detach with `Ctrl+B` `D`.

## Options

| Option | Default | Meaning |
|---|---|---|
| `--steps a,b,c` | all | Run only these steps (table above) |
| `--out DIR` | `./export-data` (`/data` in Docker) | Local folder for data, progress and logs |
| `--local-only` | off | Don't upload to S3 |
| `--check` | | Check the key and show limits, teams and an estimate; export nothing |
| `--max-pages N` | off | Trial only: at most N pages per list (and N batches of nested lists) |

In Docker, pass options after the service name: `docker compose run --rm exporter --steps issues,comments`,
or put them in `command:` in `docker-compose.yml` for `docker compose up`.

## Rate limits

### What Linear documents ([rate limiting](https://linear.app/developers/rate-limiting))

| Limit (API key) | Value | Scope |
|---|---|---|
| Requests | 2,500 per hour | per user: every key of the user shares it |
| Complexity | 3,000,000 points per hour | per user |
| One query | at most 10,000 points | |
| Plan | Business x2, Enterprise x5 | |

Complexity is worked out from the query: 0.1 point per field, 1 per object, and everything inside a
list multiplied by the page size asked for (`first`), whether or not that many rows come back. A
rate-limit hit is HTTP 429 with error code `RATELIMITED` and a `Retry-After` header.

### How the exporter stays under them

- **One lane for all API calls.** All queries spend the same two budgets, so they share one pacer.
- **The limits come from Linear's response headers**, not from settings, so Business and Enterprise
  run 2x and 5x faster on their own. The first log lines show what was read.
- **95% of each limit, evenly spaced.** A query leaves only when both budgets have room: one request
  slot and its complexity. The complexity is estimated before sending with Linear's published
  formula, then scaled by how far off that estimate has been: every response's `X-Complexity`
  updates a running ratio of real to estimated cost. A query books its send time at most 0.5 s
  ahead, so a correction applies to the very next query.
- **Threads** = `ceil(requests per second x 3 s slow response) + 1`: 3 on the standard plan, 5 on Business,
  11 on Enterprise. More would only wait for the pacer. File downloads have their own 8 threads.
- **Page sizes are as large as fit under 8,000 points** (max 250 rows), recalculated after each page
  from what Linear says it cost. Nested lists are fetched for many parents per request (aliases).
- **If Linear says less than 5% is left** (someone else using this user's quota), every worker
  waits until it refills to 10% (`WAITING_FOR_REFILL`).
- **On a 429:** every API worker pauses for `Retry-After` seconds (60 if missing), then runs at 80%
  for 10 minutes. The request is retried; a rate limit never fails an item.
- **Query too complex:** the page size or batch is halved and the request retried (`SMALLER_PAGE`).
- **Server errors, timeouts, connection resets:** 5 retries with growing waits, then the item is
  recorded as failed and the next run retries it.
- **One run at a time** per data folder (`run.lock`).

## How long it takes

Complexity, not request count, usually sets the time. `--check` estimates it for the real
workspace. With the exporter's own estimate of Linear's formula, every field included:

| Data | Points per row | Example: 20,000 issues, 80,000 comments |
|---|---|---|
| Issue | ≈ 51 | 1.0 M |
| Comment | ≈ 35 | 2.8 M |
| Nested lists per issue (history 20 rows, time in status 20, subscribers 50) | ≈ 510 per issue, charged on page size, not on rows | 10.2 M |
| Everything else | | ≈ 0.5 M |
| **Total** | | **≈ 14.5 M points, ≈ 2,500 requests** |

That is about **5 hours on the standard plan, 2.5 on Business, 1 on Enterprise**. Request count
is not the limit (2,500 requests take about an hour of the request budget). File downloads run
alongside. Linear's real charge can differ from the estimate; the exporter adjusts to the
`X-Complexity` Linear reports, and the per-minute `[status]` line shows the real pace.

## Restarting

**Run the same command again** (`docker compose up -d`). It continues where it stopped: after
`docker compose stop`, Ctrl+C, a crash, a reboot or a rate-limit pause. The data folder is the
checkpoint; there is no database.

| What | Done when | On restart |
|---|---|---|
| A page of a list | `raw/<query>/page-NNNNN.json` exists and `state/cursors/<query>.json` points past it | continues from the saved cursor |
| A whole list | `raw/<query>/_DONE.json` | skipped |
| Nested lists of a parent | its id is in `state/nested/<list>.done` | skipped; a parent cut off halfway is fetched again |
| Per-team / per-user queries | id in `state/per_parent/<query>.done` | skipped |
| A file | line with `status: uploaded` or `missing` in `manifests/files.jsonl` | skipped |
| Small single queries (`organization`, `templates`, ...) | | fetched again on every run (one request each) |
| Catch-up | `state/export.json` → `catch_up_from` | each run fetches what changed since the last finished catch-up |

**Later runs are incremental.** Once everything is done, running again only fetches what was
created or changed since the last run (into `raw/updates/<time>/`), plus the history of changed
issues. Deletions do not show up as changes. For a fresh full copy, use a new `--out` folder.

**Moving to another machine:** copy the whole data folder (`export-data/`) and run there. The
folder in S3 is a copy of the data, not of the progress files in use, so copy from the old machine.

`docker compose stop` sends one Ctrl+C: requests in flight finish and progress is saved (up to 3
minutes). A second Ctrl+C exits at once.

## Output

Locally in `export-data/`, and in S3 under `<S3_URI>/linear/`:

```
schema/introspection.json        Linear's schema as read at start-up: every type and field, with descriptions
raw/<query>/page-00001.json      one root list, one page per file, exactly as Linear returned it
raw/<query>/_DONE.json           rows and pages, written when the list is complete
raw/<query>.json                 single queries (organization, viewer, templates, ...)
raw/<query>/batch-00001.json     per-team / per-user queries, aliased a0, a1, ...
raw/nested/<list>/batch-000001.json  nested lists for many parents, aliased a0, a1, ... each with its `id`
raw/updates/<time>/...           catch-up passes, same layout
files/<path on uploads.linear.app>   the files, named after their Linear URL path
manifests/files.jsonl            per file: url, S3 key, status, size, sha256, content type, where it was found
summary.json                     coverage: rows per list, skipped steps and why, fields dropped, lists not covered
state/                           progress (cursors, done lists), events.jsonl, failures.jsonl, last-run.json, export.json
logs/export-<time>.log           the log of each run
```

How to read the data:
- A page holds `{"data": {"<query>": {"nodes": [...], "pageInfo": {...}}}}`.
- A linked object appears as `{ "id": ... }` when it is exported on its own (e.g. an issue's
  `assignee`), and in full when it is not (e.g. `documentContent` with its rich-text state).
- Nested batches: `data.a0.id` is the parent, `data.a0.history.nodes` its entries. A parent's later
  pages are in later batch files. A parent fetched again after a crash may appear twice: the newest wins.
- Files: find a file's records with `manifests/files.jsonl` (`url` → `key`), or by the
  `source-url` / `linear-parent-id` metadata on the S3 object.

## Logs

`logs/export-<time>.log` (also on screen) and `state/events.jsonl` (one JSON line per event). Every
unit of work ends in one of these states:

| State | Meaning |
|---|---|
| `STARTED`, `RESUMED` | a list began, or continued from a saved cursor |
| `SUCCESS` | a page or batch saved (rows, page size, complexity) |
| `DONE` | a list is complete |
| `SKIPPED_DONE` | finished in an earlier run |
| `SKIPPED_NO_ACCESS` | the key's user may not read it (Linear's message is in the line) |
| `SKIPPED_NOT_ON_PLAN` | the workspace's plan lacks the feature |
| `SKIPPED_NOT_IN_API` | Linear removed the query |
| `SKIPPED_NO_PARENTS` | nested lists wait for their parent list to finish |
| `NO_DATA` | the list is empty, or a parent was deleted mid-run |
| `FIELD_DROPPED` | one field the key may not read (or Linear removed) is left out from then on; the rest is saved |
| `RATE_LIMITED`, `WAITING_FOR_REFILL` | paused for Linear's limits |
| `SMALLER_PAGE` | query too complex; asked again with fewer rows |
| `RETRY` | network or server error, retrying |
| `FAILED` | gave up on this unit; also in `state/failures.jsonl`; the next run retries it |
| `UPLOADED`, `MISSING` | a file saved, or deleted from Linear (404) |
| `NOT_EXPORTED` | a list in Linear's API that no step covers: tell the maintainer |
| `TRIAL_LIMIT` | `--max-pages` reached |
| `FATAL` | the run stopped (bad key, S3 access denied) |

Every minute a `[status]` line shows the API state (running / paused / slowed), what is left of this
hour's budget, requests sent, 429s, busy workers, and per step how many units succeeded, failed or
were skipped. The last line says `finished: everything exported`, or how many failed and that
running the same command again retries them. The API key is never written to the log.

Exit codes: `0` everything exported, `1` finished with failures or files not in S3, `2` fatal
(e.g. bad key, S3 access denied, crash), `130` stopped.

## Check these on the first real run

The exporter was tested against a mock of Linear's API built from Linear's real schema (every query
it builds is valid against that schema), with injected 429s, server errors, permission errors and a
crash in the middle. These could not be tested without a real workspace:

- [ ] `--check`: the role is owner/admin, the team list includes every private team, and the limits match the plan
- [ ] Maximum page size: 250 is assumed. If Linear refuses it, the log shows `SMALLER_PAGE` and it adapts
- [ ] Trashed issues are included by `includeArchived: true` (compare with the CSV export)
- [ ] A Read-only key and `webhooks`, `admin`, `audit_log`: which are `SKIPPED_NO_ACCESS`
- [ ] Files: `uploads.linear.app` accepts the key as sent (the exporter tries `<key>` then `Bearer <key>`, and remembers which worked)
- [ ] Whether file downloads count against the API rate limit (watch `requests_remaining` in `state/ratelimit.json`)
- [ ] `FIELD_DROPPED` lines: fields the key could not read
- [ ] `NOT_EXPORTED` lines: new list queries in Linear's API
- [ ] Row counts in `summary.json` against Linear's UI and CSV export
- [ ] Real complexity per page (`complexity` in `state/events.jsonl`) against the estimate

## References

- API overview, authentication, archived items: https://linear.app/developers/graphql
- Rate limiting: https://linear.app/developers/rate-limiting
- Pagination: https://linear.app/developers/pagination
- Filtering: https://linear.app/developers/filtering
- File storage authentication: https://linear.app/developers/file-storage-authentication
- API keys: https://linear.app/docs/api-and-webhooks
- CSV export: https://linear.app/docs/exporting-data
- Audit log: https://linear.app/docs/audit-log
- Schema: https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql
- Sibling exporters with the same design: [FreJun](https://github.com/lh2-ai/FreJun-data-exporter), [Slack](https://github.com/lh2-ai/slack-exporter)
