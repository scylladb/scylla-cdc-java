// Copyright (C) 2026 ScyllaDB
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const yaml = require('js-yaml');

const workflow = yaml.load(readFileSync(join(__dirname, '../workflows/call_jira_sync.yml'), 'utf8'));
// These inspected conditions compare strings with lowercase literals. Actions
// ignores case in string comparisons; casefold these known fixture operands.
// This helper does not implement the general Actions expression language.
const routes = (action, label) => Object.entries(workflow.jobs).filter(([, job]) =>
  new Function('github', `return ${job.if}`)({event: {
    action: action.toLowerCase(), label: {name: label?.toLowerCase()}
  }})).map(([name]) => name);

test('Jira caller filters only exact omission-label add/remove events', () => {
  for (const action of ['labeled', 'unlabeled']) {
    for (const label of ['omit-from-release-notes', 'Omit-from-release-notes', 'OMIT-FROM-RELEASE-NOTES']) {
      assert.deepEqual(routes(action, label), []);
    }
    for (const label of ['bug', 'omit-from-release-notes-extra', 'OMIT-FROM-RELEASE-NOTES-extra']) {
      assert.deepEqual(routes(action, label), ['jira-sync']);
    }
  }
});

test('other Jira events reach the pinned shared workflow with its authentication', () => {
  for (const action of ['opened', 'edited', 'ready_for_review', 'review_requested', 'closed']) {
    assert.ok(workflow.on.pull_request_target.types.includes(action));
    assert.deepEqual(routes(action), ['jira-sync']);
  }
  const job = workflow.jobs['jira-sync'];
  // The shared workflow selects the Jira transition from the event action.
  assert.equal(job.with.caller_action, '${{ github.event.action }}');
  assert.match(job.uses,
    /^scylladb\/github-automation\/\.github\/workflows\/main_pr_events_jira_sync\.yml@[0-9a-f]{40}$/);
  assert.equal(job.secrets.caller_jira_auth, '${{ secrets.USER_AND_KEY_FOR_JIRA_AUTOMATION }}');
});

test('test reports use check permissions and annotate fork pull requests without writing checks', () => {
  const tests = yaml.load(readFileSync(join(__dirname, '../workflows/tests.yml'), 'utf8'));
  assert.deepEqual(tests.permissions, {contents: 'read'});
  for (const job of Object.values(tests.jobs)) {
    assert.deepEqual(job.permissions, {contents: 'read', checks: 'write'});
    const reports = job.steps.filter(step => step.uses?.startsWith('mikepenz/action-junit-report@'));
    assert.equal(reports.length, 1);
    const report = reports[0];
    assert.equal(report.if, 'always()');
    const expression = report.with.annotate_only;
    assert.match(expression, /^\$\{\{ .* \}\}$/);
    const annotateOnly = new Function('github', `return ${expression.slice(3, -2)}`);
    for (const event of [
      {event_name: 'push', event: {}, expected: false},
      {event_name: 'pull_request', event: {pull_request: {head: {repo: {
        full_name: 'scylladb/scylla-cdc-java'
      }}}}, expected: false},
      {event_name: 'pull_request', event: {pull_request: {head: {repo: {
        full_name: 'contributor/scylla-cdc-java'
      }}}}, expected: true}
    ]) {
      assert.equal(annotateOnly({repository: 'scylladb/scylla-cdc-java', ...event}), event.expected);
    }
  }
});
