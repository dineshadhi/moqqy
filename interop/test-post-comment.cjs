const { test } = require('node:test');
const assert = require('node:assert/strict');
const { postComment, MARKER } = require('./post-comment.cjs');

function fixture({ baseline = true, current = true, existing = null, event = 'pull_request', changedHead = false, fork = false, conclusion = 'success' } = {}) {
  const writes = [], reads = [], warnings = [];
  const sha = 'a'.repeat(40);
  const run = { id: 20, workflow_id: 5, event, path: '.github/workflows/interop.yml', conclusion, head_sha: sha, run_attempt: 2, created_at: '2026-12-17', pull_requests: fork ? [] : [{number: 54}] };
  let gets = 0;
  const pr = {number: 54, state: 'open', head: {sha}, base: {repo: {full_name: 'owner/moqqy'}}};
  const row = {client: 'moqqy', relay: 'other', mode: 'quic', target: 'relay', status: 'pass', reason: '', cases: [{name: 'connect', status: 'pass', reason: ''}]};
  const old = {schema: 1, runner_ref: 'runner', runs: [row]};
  const fresh = JSON.parse(JSON.stringify(old)); fresh.runs[0].status = 'fail'; fresh.runs[0].cases[0] = {name: 'connect', status: 'fail', reason: 'timeout'};
  const github = {rest: {
    actions: { getWorkflowRun: async () => ({data: run}), listWorkflowRuns: async () => ({data: {workflow_runs: baseline ? [
      {id: 99, event: 'push', created_at: '2026-12-18'}, // newer, ignored
      {id: 98, event: 'pull_request', created_at: '2026-12-16'}, // untrusted, ignored
      {id: 10, event: 'push', created_at: '2026-12-16', head_sha: 'b'.repeat(40)},
    ] : []}}) },
    repos: {listPullRequestsAssociatedWithCommit: async () => ({data: [{number: 54}]})},
    pulls: {get: async () => ({data: (++gets > 1 && changedHead) ? {...pr, head: {sha: 'new'}} : pr})},
    issues: {listComments: async () => {}, createComment: async args => writes.push(args), updateComment: async args => writes.push(args)},
  }, paginate: async () => existing ? [existing] : []};
  const args = {github, context: {repo: {owner: 'owner', repo: 'moqqy'}, payload: {workflow_run: {id: 20}, repository: {default_branch: 'main'}}}, core: {warning: msg => warnings.push(msg)}, loadReport: async id => {reads.push(id); return id === 20 ? (current ? fresh : null) : old;}};
  return {args, writes, reads, warnings, fresh};
}

test('fork PRs get a regression comment against trusted older main only', async () => {
  const f = fixture({fork: true}); await postComment(f.args);
  assert.equal(f.writes.length, 1);
  assert.equal(f.writes[0].issue_number, 54);
  assert.match(f.writes[0].body, /Regression/);
  assert.match(f.writes[0].body, /timeout/);
  assert.deepEqual(f.reads, [20, 10]);
});

test('reruns update the existing bot comment rather than creating another', async () => {
  const f = fixture({existing: {id: 123, user: {type: 'Bot'}, body: `${MARKER}\n<!-- run:20 attempt:1 -->`}});
  await postComment(f.args);
  assert.equal(f.writes[0].comment_id, 123);
  assert.match(f.writes[0].body, /attempt:2/);
});

test('old attempts and stale heads cannot overwrite newer results', async () => {
  for (const options of [{changedHead: true}, {existing: {id: 123, user: {type: 'Bot'}, body: `${MARKER}\n<!-- run:20 attempt:3 -->`}}]) {
    const f = fixture(options); await postComment(f.args); assert.equal(f.writes.length, 0);
  }
});

test('missing reports and missing baselines are explained without false regressions', async () => {
  let f = fixture({current: false, conclusion: 'failure'}); await postComment(f.args);
  assert.match(f.writes[0].body, /unavailable/);
  f = fixture({baseline: false}); await postComment(f.args);
  assert.match(f.writes[0].body, /no comparable baseline/);
  assert.doesNotMatch(f.writes[0].body, /\| Regression \|/);
});

test('scheduled and cancelled runs do not post PR comments', async () => {
  for (const options of [{event: 'schedule'}, {conclusion: 'cancelled'}]) {
    const f = fixture(options); await postComment(f.args); assert.equal(f.writes.length, 0);
  }
});
