# Linear data exporter: approach

Status: **built** as `linear_data_exporter.py`; [README.md](README.md) is how to run it. This was
the proposal. It follows the team's internal export guidelines and copies the shape of
the [FreJun](https://github.com/lh2-ai/FreJun-data-exporter), greytHR and [Slack](https://github.com/lh2-ai/slack-exporter) exporters. This document only covers what is different
about Linear.

Where the build differs from this proposal:
- The steps `issue_history`, `subscribers` and the nested parts of `project_extras` are one step,
  **`nested`**. Reactions are fetched inline with their parent, not as a step.
- **Files** are downloaded with the API key in the `Authorization` header on `uploads.linear.app`
  (raw key first, then `Bearer`, whichever works). The `public-file-urls-expire-in` header is
  **not** used: it would change the URLs inside the saved descriptions, and the data must stay raw.
- An object reference is left out when the same id already exists as a plain field
  (`fromState { id }` next to `fromStateId`). That halves the cost of issue history.
- Nested lists are batched by **complexity**, recalibrated after every batch from `X-Complexity`.
- Trial runs use `--max-pages`. There is no `--full`: a fresh full copy uses a new `--out` folder.

Facts about Linear's API come from its official docs, read on 2026-12-11 (links in
[References](#14-references)). Anything the docs do not confirm is marked **verify** and is listed
again in [§12](#12-check-these-on-the-first-real-run).

---

## 1. Shape of the solution

| Decision | Choice | Why |
|---|---|---|
| Language | Python 3.12, one file `linear_data_exporter.py`, `requests` + `boto3` | Same as FreJun and greytHR, so it is easy to review and run |
| API | Linear's **GraphQL** API, `POST https://api.linear.app/graphql` | Linear has no REST API. GraphQL is the only public API. |
| Auth | One **personal API key** from a workspace **Owner/Admin**, with **Read** permission only | The API returns only what the key's owner can see. See [§3](#3-access-and-setup). |
| Access to Linear | Read-only: queries only, never a mutation | Guidelines §1 |
| Output | Raw GraphQL responses, one file per page, unchanged | Guidelines §7 |
| State | Plain files next to the data. No database. | Guidelines §1 |
| Destination | S3 (`S3_URI`), with `--local-only` for trials | Guidelines §2 |
| Runs in | **Docker** (same pattern as greytHR) on EC2, data folder mounted as a volume | Rule 1 |
| Resume | Run the same command again | Rule 7 |

```
linear-data-exporter/
├── linear_data_exporter.py
├── requirements.txt          requests, boto3
├── Dockerfile                python:3.12-slim, non-root uid 1000, VOLUME /data
├── docker-compose.yml        env_file: .env, ./export-data:/data, stop_signal: SIGINT
├── .env.example              LINEAR_API_KEY, S3_URI
├── .dockerignore / .gitignore
└── README.md
```

### What makes Linear different from FreJun and Slack

1. **One shared limit, not one limit per endpoint.** Every query goes to the same GraphQL endpoint.
   All of them spend the same two budgets of the same user: requests per hour and **complexity
   points** per hour. So there is **one lane** for all API calls (plus a separate lane for file
   downloads). FreJun had one lane per endpoint.
2. **Complexity is usually the real limit, not request count.** See [§5](#5-rate-limits-threads-and-pacing).
3. **We choose the fields.** In GraphQL nothing comes back unless you ask for it. To collect
   "everything", the exporter reads Linear's schema (introspection) at start-up and builds each
   query from it, asking for every field of every type. When Linear adds a field, the next run
   collects it without a code change.

---

## 2. What data comes from where

### 2.1 Collected through the API

Each row is one **step** (`--steps`). Every list query uses `includeArchived: true` and
`orderBy: createdAt`, so archived items are included and the order stays stable while we page.

| Step | Data | GraphQL query | Notes |
|---|---|---|---|
| `schema` | The full API schema | introspection `__schema` | Saved as `schema/introspection.json`. Drives query building. Also documents what each field means. |
| `org` | Workspace: name, URL key, settings, plan/subscription, allowed auth methods, SCIM/SAML flags, git settings | `organization`, `viewer` | 1–2 requests |
| `users` | All members and guests: name, email, role (admin/owner/guest), active/disabled, timezone, avatar URL, created/last seen | `users(includeDisabled: true)` | Admin key sees emails |
| `teams` | Teams, settings (cycles, triage, estimates, SLA, auto-archive), and who is in each | `teams`, `teamMemberships` | Private teams only if the key owner is a member (verify) |
| `workflow` | Statuses per team, labels and label groups, templates, issue estimates config | `workflowStates`, `issueLabels`, `templates` | Small |
| `issues` | Every issue, archived and trashed included: title, description (markdown), rich-text state (`documentContent.contentState`), status, priority, estimate, assignee, delegate, creator, labels, cycle, project, milestone, parent, due date, SLA, all timestamps, branch name, URL, previous identifiers, **reactions** (a plain list, fetched inline) | `issues` | The biggest list |
| `issue_relations` | Blocks / blocked-by / related / duplicate links | `issueRelations` | |
| `issue_history` | Every change made to every issue: status, assignee, delegate, priority, labels, estimate, project, milestone, cycle, team, title, parent, SLA, releases, relation changes, who did it and when. Plus time spent in each status. | `Issue.history`, `Issue.stateHistory` (no root query; batched, see [§5.4](#54-making-each-request-worth-as-much-as-possible)) | The most expensive step |
| `subscribers` | Who follows each issue and document | `Issue.subscribers`, `Document.subscribers` | Batched with history |
| `comments` | All comments and threaded replies on issues, projects, project updates, initiatives, initiative updates: author, edit/resolve times, quoted text, body markdown, rich-text state, reactions | `comments` | |
| `attachments` | Attachment records: linked PRs, Slack threads, Figma, Zendesk, uploaded files, with metadata and source | `attachments` | Records only. Uploaded file bytes are the `files` step. |
| `cycles` | Cycles per team, with scope/progress history | `cycles` | |
| `projects` | Projects: summary, content (markdown + rich-text state), lead, members, status, dates, health, progress history, teams, labels | `projects`, `projectLabels` | |
| `project_extras` | Milestones, project updates (status posts with diff), project statuses, relations, external links, project attachments, project history | `projectMilestones`, `projectUpdates`, `projectStatuses`, `projectRelations`, nested `Project.externalLinks`, `Project.attachments`, `Project.history` | Nested ones batched like issue history |
| `initiatives` | Initiatives, sub-initiatives, their projects, updates, relations, labels, links, history | `initiatives`, `initiativeUpdates`, `initiativeToProjects`, `initiativeRelations`, `initiativeLabels`, nested `Initiative.links`, `Initiative.history` | |
| `documents` | Docs (project, team, initiative, cycle, release docs): markdown content, parent doc, access settings, author, timestamps | `documents` | Only version **metadata** of edits (`documentContentHistory`), not old text |
| `releases` | Releases, pipelines, stages, release notes, which issues shipped in which release | `releases`, `releasePipelines`, `releaseStages`, `releaseNotes`, `issueToReleases` | Only if the workspace uses Releases |
| `customers` | Customers, customer requests (needs) linked to issues/projects, tiers, statuses | `customers`, `customerNeeds`, `customerTiers`, `customerStatuses` | Only if the workspace uses Customers |
| `views` | Shared custom views with their filters, the key owner's favorites, team and workspace pinned resources | `customViews`, `favorites`, `teamPinnedResources`, `workspacePinnedResources` | Others' private views are not visible |
| `integrations` | Which integrations are connected (Slack, GitHub, Jira, …), their settings, templates, archived integrations, Jira project links, email intake addresses, OAuth apps | `integrations`, `integrationsSettings`, `integrationTemplates`, `archivedIntegrations`, `jiraProjects`, `emailIntakeAddresses`, `oauthApplications` | Configuration only |
| `webhooks` | Configured webhooks: URL, events, team, enabled, failures | `webhooks` | Admin only. **The API does return `Webhook.secret`: the exporter leaves that field out on purpose.** |
| `ai_agents` | Agent sessions and their activity on issues, agent skills | `agentSessions`, `agentActivities`, `agentSkills` | Only if used |
| `emojis` | Custom emoji | `emojis` | Image file goes to `files` |
| `misc` | External users (Slack/Intercom requesters), organization invites, time schedules (on-call), triage responsibility, SLA configurations per team, Git automation states, workflow definitions, rate-limit status | `externalUsers`, `organizationInvites`, `timeSchedules`, `triageResponsibilities`, `slaConfigurations`, `Team.gitAutomationStates`, `Team.loops`, `rateLimitStatus` | Each skips cleanly if the plan lacks the feature |
| `admin` | Active user sessions (devices, IPs), quotas, billing usage (alpha) | `userSessions`, `quotas`, `usageSpend` | Admin/owner or billing permission; skipped with a logged reason otherwise |
| `audit_log` | Audit entries: who did what, on which entity, from which IP and country | `auditEntries`, `auditEntryTypes` | **Enterprise only**, last **90 days** only, owner only. Skipped with a logged reason otherwise. |
| `files` | Bytes of every file on `uploads.linear.app`: images and files pasted into descriptions, comments, documents, project updates; uploaded attachments; custom emoji | HTTP GET on each file URL | URLs found by scanning every saved markdown field and attachment URL. Streamed to S3. |
| `catch_up` | Everything that changed while the export was running | each list query again with `filter: {updatedAt: {gt: <run start>}}` | Closes the gap of a run that takes hours |
| `upload` | Final check that every local file is in S3 | S3 `ListObjectsV2` | |

Linear's schema (checked 2026-12-09 version: 167 root queries, 60 of them paginated lists) is read at
start-up. Any list query that returns a `Connection` and is not covered above is **logged as
`NOT_EXPORTED`** in the summary, so a new Linear feature is noticed instead of silently missed.

Deliberately **not** called:

| Query | Why |
|---|---|
| `roadmaps`, `roadmapToProjects` | Deprecated: always empty. Initiatives replaced them. |
| `notifications`, `inboxNotifications`, `notificationSubscriptions`, `userSettings`, drafts | Only the key owner's own items, not the workspace's |
| `searchIssues`, `semanticSearch`, `*FilterSuggestion`, `issueTitleSuggestion…` | Search and AI helpers, no extra data, cost quota |
| `pushSubscriptionTest` | Has a side effect (sends a test notification) |
| `issueImportJqlCheck` and other import checks | Take third-party tokens, not export queries |
| Deprecated fields (`Team.private`, `Project.state`, `IssueHistory.actors`, …) | Replaced by newer fields that we do collect |

### 2.2 Not available from the API: ask for these manually

| Data | Why the API cannot give it | How to get it, and from whom |
|---|---|---|
| Private teams the key owner is not in | The API only returns what its user can see | Owner adds the key owner to every private team for the export, or creates the key themselves. Confirm the team count against Settings → Teams. |
| Other people's notifications/inbox, drafts, personal (unshared) views, favorites, notification settings | Per-user data, visible only to that user | Not exportable centrally. Usually not needed. Ask only if required. |
| Audit log older than 90 days, or any audit log on a non-Enterprise plan | Linear keeps 90 days, on Enterprise only | Nothing to recover. If needed going forward, ask the owner to set up **Stream logs** to a SIEM/webhook. |
| Old text of edited descriptions, comments and documents | Issue history only has `updatedDescription: true` and who did it. `documentContentHistory` gives version dates and authors, not the text. | Not recoverable through the API |
| Issues deleted from trash, and permanently deleted workspaces/teams | Gone from Linear | Not recoverable |
| Content behind integrations: GitHub PR diffs, Slack thread messages, Figma files, Zendesk tickets | Linear stores only the link and some metadata | Export from those tools (the Slack exporter here covers Slack) |
| Billing: invoices, payment history, seat history | Not in the public API | Owner downloads from **Settings → Billing** |
| Security configuration: SAML/SSO, SCIM, IP restrictions, allowed domains, approved apps list, API key restrictions | Some flags appear on `organization`, but the full setup is not exposed | Owner takes screenshots of Settings → Security, or writes it down |
| Integration credentials (Slack/GitHub tokens) | Not returned by the API | Not needed for an archive. Re-connect on the new side. (Webhook signing secrets *are* returned, but we skip them on purpose.) |
| Insights / dashboards (charts) | Calculated views, not stored data | Can be rebuilt from `issues` + `issue_history`. Screenshot any that matter. |
| Linear's own CSV export (cross-check) | Not data we lack, but useful to check counts | Admin (owner on Enterprise): **Settings → Administration → Import/Export → Export data**, include private teams. Linear emails a link that expires in 12 hours. Compare its issue count with ours. |

---

## 3. Access and setup

### 3.1 Which user's key

The API returns exactly what the key's owner can see, so the owner of the key decides what gets
exported:

- Use a **workspace Owner** (or an Admin on non-Enterprise plans) who is a **member of every team,
  private teams included**. On Enterprise, an Owner is also the only role that can read the audit log.
- Keys of the same user **share one rate limit**. While the export runs, that user should not run
  other API scripts or integrations with their own keys.

### 3.2 Create the personal API key

1. If the person is not an Admin: an Admin turns on **Settings → Administration → API → Member API keys**.
2. The key owner opens **Settings → Account → Security & access** (`https://linear.app/settings/account/security`)
   → **Personal API keys → New key**.
3. Name it `data-export`. Permissions: choose **Read** only (not Write, not Admin). Team access:
   **all teams**.
   - Admin scope may be needed for `webhooks`, `auditEntries` and some org settings. **Verify** on
     the first run: if those steps report `FORBIDDEN` with a Read-only key, decide whether to add
     Admin or to skip them. Never add Write.
4. Copy the key (it starts with `lin_api_`). Put it in `.env` as `LINEAR_API_KEY`.
5. Revoke the key when the export is finished.

Header format (from the docs): personal key `Authorization: <API_KEY>` with **no** `Bearer` prefix.
An OAuth token would be `Authorization: Bearer <token>`.

### 3.3 Test the key before the run

```bash
curl -s -D - https://api.linear.app/graphql -H "Content-Type: application/json" -H "Authorization: $LINEAR_API_KEY" -d '{"query":"{ viewer { name email admin } organization { name urlKey userCount } }"}'
```

Check that `admin` is `true`, and look at the `X-RateLimit-Requests-Limit` and
`X-RateLimit-Complexity-Limit` headers: they show this workspace's real limits (they are higher on
Business and Enterprise). The exporter's `--check` option does the same and also prints the teams
it can see.

### 3.4 Why not OAuth

OAuth is for apps that many users install. For a one-off export it only adds setup:

| | Personal API key | OAuth app (user actor) | OAuth client-credentials (app actor) |
|---|---|---|---|
| Setup | One key | Register app, redirect URL, sign-in flow, refresh every 24 h | Register app, enable the grant |
| Sees | Everything its user sees | Everything its user sees | **Public teams only** (unless granted per team) |
| Requests/hour | 2,500 | 5,000 | 5,000 |
| Complexity/hour | **3,000,000** | 2,000,000 | 2,000,000 |

Complexity is what limits us (see §5), and the API key has the larger complexity budget. So: API key.

### 3.5 `.env`

```bash
LINEAR_API_KEY=          # lin_api_..., see README step 2. Read permission only.
S3_URI=                  # s3://bucket/folder or access point ARN. Script adds linear/ inside it.
# AWS_ACCESS_KEY_ID= / AWS_SECRET_ACCESS_KEY= only on a machine without an IAM role
```

S3 access (IAM role, policies, test upload) is the same as FreJun README step 3, with the role
named `linear-exporter`. In Docker on EC2, set the instance metadata **hop limit to 2** so the
container can reach the role.

---

## 4. Docker

Same pattern as `greythr-data-exporter`:

```dockerfile
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
RUN useradd --create-home --uid 1000 exporter
WORKDIR /app
COPY requirements.txt . 
RUN pip install -r requirements.txt
COPY linear_data_exporter.py .
USER exporter
VOLUME ["/data"]
ENTRYPOINT ["python", "/app/linear_data_exporter.py", "--out", "/data"]
```

```yaml
services:
  exporter:
    build: .
    env_file: .env                 # secrets at run time, never in the image
    volumes:
      - ./export-data:/data        # the checkpoint: keep it between runs
    stop_signal: SIGINT            # docker compose stop = one Ctrl+C: finish in-flight work, save progress
    stop_grace_period: 3m
    restart: "no"                  # re-run yourself; the same command resumes
```

```bash
docker compose run --rm exporter --check                       # key, limits, visible teams
docker compose run --rm exporter --local-only --steps org,users,teams,issues --max-pages 3   # trial: first 3 pages per list
docker compose up -d && docker compose logs -f                 # full run, in the background
```

`.dockerignore` lets in only the script and `requirements.txt`, never `.env` or data.

---

## 5. Rate limits, threads and pacing

### 5.1 What Linear documents

| | API key (what we use) | Scope |
|---|---|---|
| Requests | **2,500 per hour** | per user: all keys of that user share it |
| Complexity | **3,000,000 points per hour** | per user |
| One query | **at most 10,000 points**, else rejected | |
| Plan multiplier | Business ×2, Enterprise ×5 | |
| Algorithm | leaky bucket, refilled continuously (`limit / hour`) | |

Complexity of a query, worked out before it runs: **0.1 point per field, 1 point per object,
and everything inside a list is multiplied by its `first` argument** (50 if not given).
Complexity is charged on `first`, **not on how many rows come back**. A `history(first: 50)` on
an issue with 3 changes still costs 50×.

Every response carries `X-RateLimit-Requests-Limit/-Remaining/-Reset` and
`X-Complexity`, `X-RateLimit-Complexity-Limit/-Remaining/-Reset` (reset = UTC epoch milliseconds).
A limit hit is **HTTP 429** with `errors[].extensions.code = "RATELIMITED"` and a `Retry-After`
header in seconds.

### 5.2 How the exporter stays under them

Nothing is a setting. Everything is taken from the headers of the first response, so a Business
or Enterprise workspace automatically runs 2× or 5× faster.

- **One API lane, two buckets.** A request waits until **both** buckets have room: one request
  slot and the query's complexity. Each query's complexity is computed locally from the same
  formula before sending, then corrected with the `X-Complexity` the response reports.
- **Pace at 95%** of each limit, evenly spaced, never in bursts:
  - standard plan: 2,375 requests/hour = one request every **1.52 s**; 2,850,000 points/hour = 792 points/s
  - Enterprise: one request every 0.30 s; 3,960 points/s
- **Trust Linear's numbers over our own.** After every response the buckets are set from
  `-Remaining` and `-Reset`. If someone else is using the same user's quota, we slow down
  automatically instead of hitting 429.
- **Remaining budget is saved** to `state/ratelimit.json`, so a restart in the same hour does not
  burst.

### 5.3 Number of threads

Workers = `ceil(requests per second × slow response time) + 1`. More threads would only queue
behind the pacer. Heavy GraphQL queries can take about 3 s, so:

| Plan | Requests/s at 95% | API workers | File-download workers |
|---|---|---|---|
| Free / Basic | 0.66 | `ceil(0.66 × 3) + 1` = **3** | 8 |
| Business | 1.32 | **5** | 8 |
| Enterprise | 3.30 | **11** | 8 |

The number is printed in the first log lines. Different steps run at the same time but share the
one API lane, so the slots are never more than the limit.

### 5.4 Making each request worth as much as possible

Since total complexity = rows × cost per row, and that total is fixed, the time an export takes is
set mostly by the complexity budget. Two rules follow:

1. **Big pages on root lists.** Page size = `min(250, floor(8,000 / cost per row))`, staying under
   the 10,000 per-query cap with a margin. Fewer requests, same complexity. (Max `first` of 250 is
   an assumption: **verify**.)
2. **Batching child lists.** Linear has no root query for issue history, state history,
   subscribers, project history or initiative history. Instead of one
   request per issue, one request asks for many issues at once with aliases:

   ```graphql
   query { i1: issue(id: "…") { history(first: 20) { nodes { …all fields… } pageInfo { hasNextPage endCursor } } }
           i2: issue(id: "…") { history(first: 20) { … } }  … }
   ```

   As many issues per request as fit under 8,000 points. `first` is set from what the issues
   actually have (start at 20; issues with more history get extra pages on their own). This cuts
   history from one request per issue to about one per 20–30 issues.
3. **References as ids only.** A linked object (assignee, project, state) is asked for as `{ id }`,
   since the object itself is exported in its own step. This keeps the cost per row low.
   Small plain lists (reactions, label ids) are fetched inline with their parent.

### 5.5 When a limit is hit anyway

| Signal | What the exporter does |
|---|---|
| HTTP 429 / `RATELIMITED` | **Pause the whole API lane** (all workers, since the limit is shared) for `Retry-After` seconds, or until `-Reset` if that is later. Log `RATE_LIMITED` as WARNING with the wait. Then run at 80% for 10 minutes. The item is retried, not failed. |
| `-Remaining` near 0 before a 429 | Wait for refill, logged as `WAITING_FOR_REFILL` (INFO). |
| Query over 10,000 points | Halve `first` (or the batch size) and retry. Logged as WARNING. |
| Repeated 429s after waiting (someone else using the quota) | Keep pausing, back off up to 15 min, never give up on a rate limit. |
| `uploads.linear.app` returns 429 | File lane pauses on its own (`Retry-After`, else 60 s), API lane continues. Whether file downloads count against API limits: **verify**. |

---

## 6. Steps, checkpoints and resuming

### 6.1 Order

```
schema → org, users, teams, workflow           (small, needed by the rest)
       → issues, comments, attachments, issue_relations, cycles, projects, initiatives,
         documents, releases, customers, views, integrations, webhooks, ai_agents,
         emojis, misc, admin, audit_log         (in parallel, one shared API lane)
       → issue_history + subscribers, project_extras (needs the parent ids)
       → files                                  (starts as soon as markdown is saved; own lane)
       → catch_up → upload
```

### 6.2 Units of work and checkpoints

| Unit | Done when | On restart |
|---|---|---|
| A page of a root list | `raw/<entity>/page-NNNNN.json` exists, and `state/cursors/<entity>.json` has its `endCursor` | Continue from the saved cursor. Pages are never re-fetched. |
| A whole list | `raw/<entity>/_DONE.json` (row count, run id, time) | Skipped |
| A history batch | `raw/issue_history/batch-NNNNNN.json` exists, and every issue id in it is in `state/history_done.txt` | Only missing issues are queued |
| A file | its line in `manifests/files.jsonl` has `status: uploaded` and a sha256 | Skipped |
| `catch_up` | `_DONE.json` holding the `updatedAt` boundary it used | The next run starts from that boundary (incremental) |

- Lists are ordered by `createdAt`, so a saved cursor stays valid between runs. Ordering by
  `updatedAt` would move items while we page.
- Files are written atomically (`.tmp` then rename). A crash never leaves a half file that looks done.
- **Run lock** (`run.lock`, `fcntl`): a second copy on the same folder refuses to start, since it
  would share the same rate limit.
- **Ctrl+C / `docker compose stop`** finishes in-flight requests and saves cursors. A second Ctrl+C
  exits at once.
- **Crash or machine restart:** run the same command (`docker compose up -d`). It continues from the
  cursors. No one needs to know which step failed.

### 6.3 Later runs: incremental

A run on a folder that already holds a finished export only fetches what changed:
`filter: { updatedAt: { gt: <start of last finished run> } }` on each list, and history for those
issues. Deletions do not show up as changes. A full run with `--full` refreshes everything.

---

## 7. Logging: every state of every item

Two outputs, both uploaded to S3 at the end:

- `logs/export-<run>.log`: human-readable, also on screen.
- `state/events.jsonl`: one JSON line per event, for counting and grepping.

### 7.1 States

| State | Level | Meaning |
|---|---|---|
| `STARTED` | INFO | step or unit began |
| `SUCCESS` | INFO | unit saved: entity, page/batch, rows, complexity used |
| `SKIPPED_DONE` | INFO | already done in an earlier run |
| `SKIPPED_NO_ACCESS` | WARNING | `FORBIDDEN` for this step (role, plan or scope), with Linear's message |
| `SKIPPED_NOT_ON_PLAN` | INFO | feature not in this workspace's plan (e.g. audit log, customers) |
| `NO_DATA` | INFO | the list was empty |
| `RATE_LIMITED` | WARNING | 429, wait time and which limit |
| `WAITING_FOR_REFILL` | INFO | paced wait because the budget is low |
| `RETRY` | WARNING | attempt n of 5, reason, wait |
| `FAILED` | ERROR | gave up on this unit; also written to `state/failures.jsonl` |
| `FATAL` | CRITICAL | run stopped (bad key, S3 access denied) |
| `UPLOADED` | INFO | file in S3: key, size, sha256 |
| `NOT_EXPORTED` | WARNING | a list query exists in the schema that no step covers |

### 7.2 Every minute, one status line

```
[status] api: running  req 1,912/2,500 left  complexity 2.31M/3.00M left  workers 3/3 busy
         issues 41/120 pages  comments done  history 3,200/20,140 issues  files 812 up / 3 failed / 410 queued
```

### 7.3 First and last lines

- First: settings file used, steps, destination, plan and limits read from headers, page sizes,
  worker counts, key owner's name and role (never the key).
- Last: `finished: everything exported`, or the counts that failed and the exact command to retry.
- Also: `state/last-run.json` (steps, start/end, stopped early, failures) and `summary.json`
  (rows per entity, files, steps skipped and why, `NOT_EXPORTED` queries). That is the coverage report.

Crashes reach the log (catch-all plus `threading.excepthook`). The API key and signed URL query
strings are never logged.

---

## 8. Handling every API response

GraphQL often answers **HTTP 200 with an `errors` array**, so the status code alone is not
enough. Every response is sorted into one bucket:

| Response | Bucket | Action |
|---|---|---|
| 200, `data` present, no `errors` | OK | save page, advance cursor |
| 200, `data` present **and** `errors` (partial) | Permanent for some fields | Save the page as is. Log which field paths failed. Record in `failures.jsonl`. If a field fails on every page (e.g. needs admin), drop it from the query for the rest of the run and log `SKIPPED_NO_ACCESS` once. |
| `errors[].extensions.code = RATELIMITED` (HTTP 429) | Retryable | §5.5 |
| `AUTHENTICATION_ERROR` / HTTP 401 | Fatal | stop all lanes, exit 2: "key invalid or revoked" |
| `FORBIDDEN` on a whole step | Skip step | `SKIPPED_NO_ACCESS` with Linear's message, carry on |
| `GRAPHQL_VALIDATION_FAILED` (unknown field, schema changed) | Self-heal once | Reload the schema, rebuild the query, retry. If it still fails: `FAILED`. |
| Query too complex | Retryable | halve `first` / batch size |
| `INVALID_INPUT` / `BAD_USER_INPUT` | Permanent for this unit | `FAILED`, carry on |
| `ENTITY_NOT_FOUND` for one id (deleted mid-run) | No data | log INFO, mark done |
| `INTERNAL_SERVER_ERROR`, HTTP 5xx, timeouts, connection reset | Retryable | 5 retries, exponential backoff with jitter (2, 4, 8, 16, 32 s), then `FAILED` |
| HTML or non-JSON body, or JSON without `data` | Permanent for this unit | `FAILED`. Never counted as "0 rows". |
| `pageInfo.endCursor` repeats, or `hasNextPage` true with no cursor | Bug guard | stop that list with `FAILED` |
| Files: 200 | OK | check `Content-Type` is not HTML, stream to S3, sha256 |
| Files: 401/403 | Retry once with a fresh signed URL (`public-file-urls-expire-in`) re-fetched from the parent record, then `FAILED` |
| Files: 404 | No data | file was deleted, record `missing` in the manifest |
| S3 `AccessDenied`, no AWS credentials | Fatal | exit 2 |

Also: compare row counts with Linear's own counts where they exist (`organization.userCount`,
`Team.issueCount(includeArchived: true)`) and with the CSV export from §2.2, and warn on a mismatch.

Exit codes: `0` all done, `1` finished with failures, `2` fatal, `130` stopped.

---

## 9. Files

- URLs are collected from every markdown field already saved (issue descriptions, comments,
  documents, project/initiative descriptions and updates) and from attachment URLs on
  `uploads.linear.app`, plus custom emoji URLs.
- Files on `uploads.linear.app` need authentication. Two options; the plan is to use the first and
  keep the second as fallback:
  1. Send the request header `public-file-urls-expire-in: 3600` with the GraphQL query, so the file
     URLs in the response come back **signed for 1 hour**. Download those without sending the API
     key. A link that has expired is refreshed by re-fetching its parent record.
  2. Send the same `Authorization` header to `uploads.linear.app` (Linear's own host). Whether the
     raw-key format works there or only `Bearer`: **verify**.
- The API key is never sent to any other host. Links to GitHub, Figma, Google Drive and others are
  kept as links only.
- Streamed straight to S3 in 8 MB multipart parts, sha256 while streaming, named
  `files/<upload-id>/<original name>`, with the parent ids (issue/comment/document) in the
  manifest and in S3 object metadata.

---

## 10. Output layout (S3 `…/linear/` and local `--out`)

```
linear/
├── schema/introspection.json
├── raw/
│   ├── organization.json  viewer.json
│   ├── users/page-00001.json …           teams/  team_memberships/  workflow_states/  labels/  templates/
│   ├── issues/page-00001.json … _DONE.json
│   ├── comments/  attachments/  issue_relations/  cycles/  projects/  project_updates/ …
│   ├── issue_history/batch-000001.json …
│   └── audit_entries/ …
├── files/<upload-id>/<name>
├── manifests/files.jsonl
├── state/  cursors/*.json  history_done.txt  ratelimit.json  failures.jsonl  events.jsonl  last-run.json
├── summary.json
└── logs/export-<run>.log
```

---

## 11. How long it takes (example)

> Superseded: with every field of the real schema the estimate is about 14.5 M points (≈5 h on
> the standard plan) for this example. See README "How long it takes".

Example workspace: 20,000 issues, 80,000 comments, about 15 history entries per issue, standard
plan (2,850,000 points and 2,375 requests per hour at 95%).

| Data | Requests | Complexity |
|---|---|---|
| Issues (≈25 points/row, 250/page) | 80 | 0.5 M |
| Comments (≈10 points/row) | 320 | 0.8 M |
| History, batched (≈15 points/row, `first: 20` × 25 issues per request) | 800 + extra pages | 6.0 M |
| Everything else | ≈300 | ≈0.5 M |
| **Total** | **≈1,500** | **≈7.8 M** |

Requests need about 40 minutes of budget. Complexity needs about **2.7 hours**. So complexity sets
the time: **about 3 hours** on Free/Basic, 1.5 h on Business, 35 min on Enterprise, plus file
downloads in parallel. The `--check` option prints this estimate for the real workspace using
`organization` counts.

---

## 12. Check these on the first real run

- [ ] Maximum `first` (assumed 250)
- [ ] `includeArchived: true` also returns **trashed** issues, or whether they need a separate filter
- [ ] A **Read-only** key can query `webhooks`, `auditEntries`, `organization` security fields; if not, decide whether to add Admin
- [ ] An Admin/Owner key sees **private teams** they are not a member of (assumed no)
- [ ] `uploads.linear.app`: signed URLs via `public-file-urls-expire-in` work; raw key vs `Bearer` on that host
- [ ] File downloads count against API rate limits or not
- [ ] Rate-limit headers are present on 429 responses
- [ ] Root `comments` returns thread replies too, not just top-level comments
- [ ] Cost of inline lists (`reactions`) in the complexity formula
- [ ] Our counts match `Team.issueCount(includeArchived: true)` and Linear's CSV export

## 13. Open questions for you

1. Which plan is the workspace on (sets speed, and whether the audit log exists)?
2. Who will create the key: an Owner who is in every private team?
3. Is a Read-only key enough, or may we add Admin if `webhooks`/`auditEntries` need it?
4. Do we also want the **incremental** mode (§6.3) for repeated runs, or is this a one-time export?
5. Plain export with `docker compose` on EC2 like greytHR, or a small web UI like the Slack exporter?

## 14. References

- API overview, auth header, archived items, images: https://linear.app/developers/graphql
- Rate limiting: https://linear.app/developers/rate-limiting
- Pagination: https://linear.app/developers/pagination
- Filtering: https://linear.app/developers/filtering
- OAuth 2.0: https://linear.app/developers/oauth-2-0-authentication
- File storage authentication: https://linear.app/developers/file-storage-authentication
- API keys and webhooks (creating keys, permissions): https://linear.app/docs/api-and-webhooks
- Exporting data (CSV): https://linear.app/docs/exporting-data
- Audit log: https://linear.app/docs/audit-log
- Schema (public SDK): https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql
