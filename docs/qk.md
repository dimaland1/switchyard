# Switchyard in front of qk

This page measures what [qk](https://github.com/dimaland1/qk) has to read when
an agent works through it, before Switchyard changes anything about the
requests. It is the baseline the next changes are measured against.

## What qk already reuses

From qk's source (version 0.7.0, `engine/src/dialogue.rs`, `saved.rs`,
`server.rs`), not from its README:

- **One conversation in memory.** If a new prompt extends the tokens in
  memory, qk reads only the new ones. qk also sets a marker at the end of
  each prompt: when the client sends the previous response back in another
  form (reasoning removed, whitespace trimmed), qk returns to the marker and
  reads from there, instead of from the start. Only one conversation is
  held: another one in between (OpenCode's title request, a second session)
  replaces it.
- **Saved reads on disk** (`--saved`). A saved read is identified by its exact
  token sequence and by the model's fingerprint (file names and sizes, and a
  computation version). When the conversation in memory does not match, qk
  looks for the saved read sharing the longest token prefix with the new
  prompt and resumes from the furthest checkpoint inside that prefix. The
  first token that differs ends the reuse; everything after it is read again
  from that checkpoint.
- **Where checkpoints are.** Every 1,024 tokens; at the end of the leading
  messages that share the first message's role (the agent's instructions);
  at the end of the prompt; and, when a resume had to re-read at least 256
  tokens, at the point where the prompt left the saved read, so the next
  conversation that diverges there resumes there. Reads under 400 tokens are
  not saved; the folder is capped at 6 GB, oldest first. qk's README says
  NemoChonk's reads are not saved to disk yet; everything below is Qwen4.
- **Prompt order.** qk renders its own first system message: the reasoning
  effort ("Reasoning effort is set to high."), then the tool definitions.
  The client's messages, its system prompt included, come after. So tool
  definitions are not invalidated by anything in the client's system
  prompt, but a different reasoning effort invalidates everything.
- **`--keep-reasoning`** keeps up to 2,048 past responses in qk's process
  memory (position, text, tool calls, and the exact tokens written) and
  puts the exact tokens back when the client returns a matching response.
  They are lost when qk restarts.

## What OpenCode sends

Recorded through Switchyard (`record_dir`), OpenCode 1.18.31, one task: read
`notes.txt`, write a 60-line `quiz.py`, write `reponse.txt`.

- Four requests. First a title request (3 messages, no tools, 627 tokens),
  sent at the same time as the first real request; Switchyard queued it
  (`max_concurrent: 1`). Then three agent turns of 10,759, 10,905 and 12,279
  tokens, 8 tools.
- OpenCode's system message is 27,125 characters. Its `<env>` block (working
  directory, git repository or not, platform, today's date) starts at
  character 8,700; 18,229 characters follow it (the list of skills, among
  others). A new working folder or a new day changes the prompt there.

## How it was measured

- `scripts/qk/record-session.sh` ran the task live: OpenCode → Switchyard →
  qk, in a throw-away folder, with qk's saved reads in a folder of their own.
- `scripts/qk/replay.sh` sent the four recorded requests again in five
  situations, restarting qk before each so that only its saved reads carried
  over. Each request had `max_tokens: 1`: qk reads the prompt and writes one
  token, which measures reading.
- qk's own log gives, per request, the prompt tokens, the tokens it read and
  the tokens it resumed from disk; `qkreplay` reads it.
- Machine: AMD Ryzen 5 7600, 32 GB, Windows 11. qk 0.7.0, Qwen4-35B-A3B
  Q4_K_M, `--reasoning high`. 2026-12-21.

## Results

The live session took 447 s. qk read 627 tokens (title, 17.8 s), then all
10,759 tokens of the first turn (237.5 s, about 45 tokens/s), then **87** and
**28** tokens for the next two turns: within an uninterrupted session it
re-read almost nothing, the 1,346-token file it had just written included.

Replays:

| run | prompt tokens | read by qk | reused | resumed from disk | reading time |
|---|---|---|---|---|---|
| 1. direct, cold | 34,570 | 12,906 | 62.7 % | 0 | 287.7 s |
| 2. direct, warm | 34,570 | 1,520 | 95.6 % | 11,386 | 37.8 s |
| 3. direct, from another folder | 34,575 | 7,161 | 79.3 % | 5,747 | 163.3 s |
| 4. through Switchyard, warm | 34,570 | 1,519 | 95.6 % | 11,386 | 37.0 s |
| 5. through Switchyard, a folder never seen | 34,575 | 6,810 | 80.3 % | 6,097 | 155.3 s |

## What the numbers say

1. **Saved reads already do most of the work.** Warm, the first turn resumes
   entirely from disk (10,759 tokens in 0.1 s) and reading drops from 288 s
   to 38 s.
2. **A new working folder costs about two minutes.** The first turn re-reads
   5,640 tokens (125 s): qk resumes from its last 1,024-token checkpoint
   before the `<env>` block (5,120 tokens) and reads everything after it. A
   new day does the same through the date. It happens once per folder per
   day, since qk then saves a checkpoint at the divergence. Moving what
   changes to the end of the prompt targets exactly this.
3. **Re-reading past responses is small in a live session.** 87 and 28
   tokens. The replay shows the other case: when the previous response is
   not in qk's memory (qk restarted, or another conversation came in
   between), the last turn re-reads 1,374 tokens (32 s). That is the case a
   store of past responses would address. Whether Switchyard can help there
   is open: it can only send text back, and qk must then produce exactly
   the tokens it wrote. To be measured before anything is built.
4. **Switchyard changes nothing to what qk reads** (1,519 against 1,520
   tokens). Run 5's folder differs from run 3's by one character, which moved
   the divergence (5,470 tokens resumed instead of 5,120); runs 3 and 5 are
   close, not identical, conditions.

## Limits

- One task, one session, one machine.
- With `max_tokens: 1` the time to first token is the reading time plus one
  token. qk samples (temperature 1.0, seed from the clock), so the single
  token differs between runs, and sometimes none is shown (qk holds back
  text that may start a tool call or a stop sequence). Those requests show
  "-". The reading time from qk's log is the measure to compare.
- The replay sends recorded responses back, not the ones qk would write: it
  reproduces the reads of a conversation whose responses are not in qk's
  memory, which is the worst case for turns after the first.

## Proposals for qk (not done)

- Report in the API what qk now only logs: OpenAI's
  `usage.prompt_tokens_details.cached_tokens` (prompt tokens minus tokens
  read), and the tokens resumed from disk. `qkreplay` would no longer parse
  the log, and Switchyard could record reuse for every request in normal use.

## Per-request tables

Produced by `scripts/qk/replay.sh`. One correction by hand: in run 4,
request 3 printed a first token at 0.0 s although no visible token came;
`qkreplay` now prints "-" in that case.

#### 1. direct, cold

| request | messages | tools | prompt tokens | read by qk | from disk | read s | first token s | total s | status |
|---|---|---|---|---|---|---|---|---|---|
| 00001-173827.995.json | 3 | 0 | 627 | 627 | 0 | 14.7 | 14.9 | 14.9 | 200 |
| 00002-173828.763.json | 2 | 8 | 10759 | 10759 | 0 | 235.4 | 235.6 | 235.6 | 200 |
| 00003-174306.755.json | 4 | 8 | 10905 | 146 | 0 | 5.4 | 5.6 | 5.6 | 200 |
| 00004-174541.353.json | 7 | 8 | 12279 | 1374 | 0 | 32.2 | 32.4 | 32.4 | 200 |

Totals: 4 requests (0 failed), 34570 prompt tokens, 12906 read by qk (62.7 % reused), 0 resumed from disk, 287.7 s reading, 288.5 s to first tokens, 288.5 s in all.

#### 2. direct, warm (saved reads from run 1)

| request | messages | tools | prompt tokens | read by qk | from disk | read s | first token s | total s | status |
|---|---|---|---|---|---|---|---|---|---|
| 00001-173827.995.json | 3 | 0 | 627 | 0 | 627 | 0.0 | 2.1 | 2.1 | 200 |
| 00002-173828.763.json | 2 | 8 | 10759 | 0 | 10759 | 0.1 | 0.3 | 0.4 | 200 |
| 00003-174306.755.json | 4 | 8 | 10905 | 146 | 0 | 5.7 | 5.9 | 5.9 | 200 |
| 00004-174541.353.json | 7 | 8 | 12279 | 1374 | 0 | 32.0 | 32.2 | 32.2 | 200 |

Totals: 4 requests (0 failed), 34570 prompt tokens, 1520 read by qk (95.6 % reused), 11386 resumed from disk, 37.8 s reading, 40.5 s to first tokens, 40.6 s in all.

#### 3. direct, same session from another folder

| request | messages | tools | prompt tokens | read by qk | from disk | read s | first token s | total s | status |
|---|---|---|---|---|---|---|---|---|---|
| 00001-173827.995.json | 3 | 0 | 627 | 0 | 627 | 0.0 | 2.1 | 2.1 | 200 |
| 00002-173828.763.json | 2 | 8 | 10760 | 5640 | 5120 | 125.2 | 125.4 | 125.4 | 200 |
| 00003-174306.755.json | 4 | 8 | 10907 | 147 | 0 | 5.4 | 5.6 | 5.6 | 200 |
| 00004-174541.353.json | 7 | 8 | 12281 | 1374 | 0 | 32.7 | 32.9 | 32.9 | 200 |

Totals: 4 requests (0 failed), 34575 prompt tokens, 7161 read by qk (79.3 % reused), 5747 resumed from disk, 163.3 s reading, 166.0 s to first tokens, 166.0 s in all.

#### 4. through Switchyard, warm

| request | messages | tools | prompt tokens | read by qk | from disk | read s | first token s | total s | status |
|---|---|---|---|---|---|---|---|---|---|
| 00001-173827.995.json | 3 | 0 | 627 | 0 | 627 | 0.0 | 2.1 | 2.1 | 200 |
| 00002-173828.763.json | 2 | 8 | 10759 | 0 | 10759 | 0.1 | 0.4 | 0.4 | 200 |
| 00003-174306.755.json | 4 | 8 | 10905 | 145 | 0 | 5.6 | - | 5.8 | 200 |
| 00004-174541.353.json | 7 | 8 | 12279 | 1374 | 0 | 31.3 | 31.5 | 31.5 | 200 |

1 request produced no visible token ("-"), left out of the first-token sum.
Totals: 4 requests (0 failed), 34570 prompt tokens, 1519 read by qk (95.6 % reused), 11386 resumed from disk, 37.0 s reading, 34.0 s to first tokens, 39.9 s in all.

#### 5. through Switchyard, from a folder never seen

| request | messages | tools | prompt tokens | read by qk | from disk | read s | first token s | total s | status |
|---|---|---|---|---|---|---|---|---|---|
| 00001-173827.995.json | 3 | 0 | 627 | 0 | 627 | 0.0 | 2.1 | 2.1 | 200 |
| 00002-173828.763.json | 2 | 8 | 10760 | 5290 | 5470 | 118.5 | 118.7 | 118.7 | 200 |
| 00003-174306.755.json | 4 | 8 | 10907 | 146 | 0 | 5.3 | 5.5 | 5.5 | 200 |
| 00004-174541.353.json | 7 | 8 | 12281 | 1374 | 0 | 31.5 | 31.7 | 31.7 | 200 |

Totals: 4 requests (0 failed), 34575 prompt tokens, 6810 read by qk (80.3 % reused), 6097 resumed from disk, 155.3 s reading, 158.0 s to first tokens, 158.1 s in all.

