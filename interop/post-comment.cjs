// Runs only from the default branch in the privileged workflow_run job.
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const { execFileSync } = require('node:child_process');
const MARKER = '<!-- moqqy-interop-report -->';

async function postComment({ github, context, core, loadReport }) {
  const repo = context.repo;
  const { data: run } = await github.rest.actions.getWorkflowRun({ ...repo, run_id: context.payload.workflow_run.id });
  if (run.event !== 'pull_request' || run.conclusion === 'cancelled' || run.path !== '.github/workflows/interop.yml') return;
  let refs = run.pull_requests || [];
  if (!refs.length) {
    refs = (await github.rest.repos.listPullRequestsAssociatedWithCommit({ ...repo, commit_sha: run.head_sha })).data;
  }
  const candidates = await Promise.all(refs.map(ref => github.rest.pulls.get({ ...repo, pull_number: ref.number })));
  const prs = candidates.map(r => r.data).filter(pr => pr.state === 'open' && pr.head.sha === run.head_sha && pr.base.repo.full_name === `${repo.owner}/${repo.repo}`);
  if (!prs.length) return;

  const read = loadReport || (async runId => {
    const artifacts = await github.paginate(github.rest.actions.listWorkflowRunArtifacts, { ...repo, run_id: runId, per_page: 100 });
    const artifact = artifacts.find(a => a.name === 'interop-pr-report' && !a.expired);
    if (!artifact || artifact.size_in_bytes > 2 * 1024 * 1024) return null;
    const { data } = await github.rest.actions.downloadArtifact({ ...repo, artifact_id: artifact.id, archive_format: 'zip' });
    const dir = fs.mkdtempSync(path.join(process.env.RUNNER_TEMP || os.tmpdir(), 'interop-report-'));
    try {
      const archive = path.join(dir, 'report.zip');
      fs.writeFileSync(archive, Buffer.from(data));
      return JSON.parse(execFileSync('python3', [path.join(__dirname, 'pr_report.py'), '--read-archive', archive], { maxBuffer: 3 * 1024 * 1024, encoding: 'utf8' }));
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
  async function safelyRead(id) {
    try { return await read(id); }
    catch (error) { core.warning(`No usable interop report for run ${id}: ${error.message}`); return null; }
  }
  const current = await safelyRead(run.id);
  let baseline = null, baselineRun = null;
  if (current) {
    // Only trusted default-branch runs establish a baseline. Never compare
    // against another PR, a newer run, or a different runner revision.
    const { data } = await github.rest.actions.listWorkflowRuns({ ...repo, workflow_id: run.workflow_id, branch: context.payload.repository.default_branch, status: 'success', per_page: 30 });
    for (const candidate of data.workflow_runs) {
      if (candidate.event === 'pull_request' || candidate.created_at > run.created_at) continue;
      const report = await safelyRead(candidate.id);
      if (report && report.runs.length && report.runner_ref === current.runner_ref) {
        baseline = report; baselineRun = candidate; break;
      }
    }
  }
  const details = execFileSync('python3', [path.join(__dirname, 'pr_report.py'), '--render'], {
    input: JSON.stringify({ current, baseline }), encoding: 'utf8', maxBuffer: 256 * 1024,
  }).trim();
  // Construct URLs and identities from authenticated API data, not artifact text.
  const runUrl = `https://github.com/${repo.owner}/${repo.repo}/actions/runs/${run.id}`;
  const identity = `<!-- run:${run.id} attempt:${run.run_attempt} -->`;
  let body = `${MARKER}\n${identity}\n## Interop results (draft-18)\n\nCommit ${run.head_sha.slice(0, 12)} · [Run and full logs](${runUrl}) · Workflow: ${run.conclusion}\n\n`;
  if (baselineRun) body += `Baseline: [main ${baselineRun.head_sha.slice(0, 12)}](https://github.com/${repo.owner}/${repo.repo}/actions/runs/${baselineRun.id})\n\n`;
  body += details;
  if (run.conclusion !== 'success' && current) body += '\n\nThe workflow did not finish successfully; results may be incomplete. See the run for infrastructure/build errors.';
  for (const pr of prs) {
    const latest = (await github.rest.pulls.get({ ...repo, pull_number: pr.number })).data;
    if (latest.state !== 'open' || latest.head.sha !== run.head_sha) continue;
    const comments = await github.paginate(github.rest.issues.listComments, { ...repo, issue_number: pr.number, per_page: 100 });
    const existing = comments.find(c => c.user?.type === 'Bot' && c.body?.startsWith(MARKER));
    const previous = existing?.body.match(/<!-- run:(\d+) attempt:(\d+) -->/);
    if (previous && (Number(previous[1]) > run.id || (Number(previous[1]) === run.id && Number(previous[2]) > run.run_attempt))) continue;
    if (existing) await github.rest.issues.updateComment({ ...repo, comment_id: existing.id, body });
    else await github.rest.issues.createComment({ ...repo, issue_number: pr.number, body });
  }
}

module.exports = { postComment, MARKER };
