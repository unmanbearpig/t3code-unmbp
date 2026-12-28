# Attention hook

Tell another program which threads wait on you and which finished runs you haven't
opened yet: for example to light a keyboard or play a sound. Each server reports only the threads it
runs, so with several linked machines each change is reported once.

## Setup

Edit the environment's `<t3-home>/userdata/settings.json`. T3 Code reads the file as soon
as it's saved; no restart.

```json
{
  "attentionHook": {
    "urls": ["http://laptop-a:7744/v1/attention", "http://laptop-b:7744/v1/attention"],
    "command": "",
    "machine": "",
    "repeatSeconds": 60
  }
}
```

- `urls`: each change is POSTed to every URL as JSON (3 s timeout, no retries).
- `command`: run with `/bin/sh -c`, the same JSON on stdin (10 s timeout).
- `machine`: the name sent as `machine`; defaults to the short hostname.
- `repeatSeconds`: how often the full list of waiting threads is sent again (10–3600).

The hook is off while `urls` is empty and `command` is empty.

## Payload

```json
{
  "machine": "genmac",
  "full": false,
  "threads": [{ "id": "thread-id", "title": "Fix login", "project": "app", "state": "attention" }]
}
```

- `attention`: the thread waits on you (an approval, a question, a background task that
  needs you). Requests older than 6 hours count as abandoned.
- `done` / `failed`: the latest run ended and you haven't opened the thread since. Lasts
  until you open it. Only threads you started: a sub-agent or delegated task ending is not
  reported (its questions are). Runs that ended more than 6 hours ago don't count.
  As in the sidebar, settled and snoozed threads don't count, and `done` waits for
  background work the agent is waiting on.
- `clear`: none of the above.

At startup and every `repeatSeconds` the server sends `full: true` with every thread in
`attention`, `done` or `failed` (an empty list when none). A receiver can drop this machine's threads that the
list leaves out, and expire threads that stop being repeated, so a missed message or a
server that went away never leaves a stale state behind.
