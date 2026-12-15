// Copyright (C) 2026 ScyllaDB
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {mkdtempSync, readFileSync, rmSync} = require('node:fs');
const {tmpdir} = require('node:os');
const {join} = require('node:path');
const yaml = require('js-yaml');
const {snapshot, eligible, prepare, verify} = require('./label-release-notes.cjs');

const config = yaml.load(readFileSync(join(__dirname, '../labeler.yml'), 'utf8'));
const workflow = yaml.load(readFileSync(join(__dirname, '../workflows/label-release-notes.yml'), 'utf8'));
const repo = {owner: 'scylladb', repo: 'scylla-cdc-java'};
const pr = {head: {sha: 'a'.repeat(40)}, base: {sha: 'b'.repeat(40)}, changed_files: 1};
const support = [{filename: 'README.md', status: 'modified'}];
const clone = value => JSON.parse(JSON.stringify(value));

function client(files = support) {
  const state = {pr: clone(pr), files: clone(files), gets: 0};
  const github = {rest: {pulls: {
    get: async () => { state.gets++; return {data: clone(state.pr)}; },
    listFiles: () => {}
  }}, paginate: async (_method, request) => {
    assert.deepEqual(request, {...repo, pull_number: 232, per_page: 100});
    return clone(state.files);
  }};
  return {github, state};
}

test('the same policy accepts support mixtures and both support rename paths', () => {
  assert.equal(eligible([{filename: 'README.md'},
    {filename: 'scylla-cdc-driver4/src/test/java/Foo.java'}], config), true);
  assert.equal(eligible([{filename: 'README.md', previous_filename: 'CHANGELOG.md'}], config), true);
  assert.equal(eligible([], config), false);
});

test('production changes, either unsafe rename endpoint and release tooling stay visible', () => {
  for (const path of ['pom.xml', 'Makefile', 'scylla-cdc-lib/src/main/java/Foo.java',
    '.github/workflows/release.yml', '.github/labeler.yml', '.github/package-lock.json',
    'scripts/release/publish.py', 'unknown.txt']) {
    assert.equal(eligible([{filename: 'README.md'}, {filename: path}], config), false, path);
    assert.equal(eligible([{filename: 'README.md', previous_filename: path}], config), false, path);
    assert.equal(eligible([{filename: path, previous_filename: 'README.md'}], config), false, path);
  }
});

test('unsupported policy shapes fail rather than ignoring additional conditions', () => {
  for (const policy of [{}, {'omit-from-release-notes': []},
    {...config, another: []}, {'omit-from-release-notes': [{any: []}]}]) {
    assert.throws(() => eligible(support, policy), /Unsupported/);
  }
});

test('a complete unchanged API listing is accepted', async () => {
  const {github} = client();
  assert.deepEqual(await snapshot(github, repo, 232),
    {head: pr.head.sha, base: pr.base.sha, count: 1, files: [{filename: 'README.md', previous_filename: undefined}]});
});

test('incomplete, duplicated and truncated large listings fail', async () => {
  for (const [files, count] of [[[], 1], [[...support, ...support], 2], [support, 3001]]) {
    const {github, state} = client(files); state.pr.changed_files = count;
    await assert.rejects(snapshot(github, repo, 232), /incomplete or duplicated/);
  }
});

test('head, base or changed-file count changes while fetching files fail', async () => {
  for (const change of [data => {data.head.sha = 'c'.repeat(40);},
    data => {data.base.sha = 'c'.repeat(40);}, data => {data.changed_files = 2;}]) {
    const {github, state} = client();
    github.paginate = async () => { change(state.pr); return support; };
    await assert.rejects(snapshot(github, repo, 232), /Pull request changed/);
  }
});

test('missing rename sources and malformed metadata fail closed', async () => {
  for (const files of [[{filename: 'README.md', status: 'renamed'}],
    [{filename: '', status: 'modified'}], [{filename: 'README.md', status: 'modified', previous_filename: 42}]]) {
    const {github} = client(files);
    await assert.rejects(snapshot(github, repo, 232), /invalid current or previous filename/);
  }
  for (const invalid of [-1, 1.5, null]) {
    const {github, state} = client(); state.pr.changed_files = invalid;
    await assert.rejects(snapshot(github, repo, 232), /Invalid pull request file snapshot/);
  }
});

test('file-fetch errors remain failures', async () => {
  const {github} = client();
  github.paginate = async () => {throw new Error('API unavailable');};
  await assert.rejects(snapshot(github, repo, 232), /API unavailable/);
});

test('classification is checked against its original complete snapshot', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'release-notes-'));
  try {
    const path = join(dir, 'snapshot.json');
    const {github, state} = client();
    assert.equal(await prepare(github, repo, 232, path, join(__dirname, '../labeler.yml')), true);
    await verify(github, repo, 232, path, 'omit-from-release-notes');
    state.pr.head.sha = 'c'.repeat(40);
    await assert.rejects(verify(github, repo, 232, path, 'omit-from-release-notes'), /changed during/);
    state.pr = clone(pr); state.files = [{filename: 'pom.xml', status: 'modified'}];
    await assert.rejects(verify(github, repo, 232, path, 'omit-from-release-notes'), /changed during/);
  } finally {rmSync(dir, {recursive: true, force: true});}
});

test('preparation rejects a production file renamed into a test path', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'release-notes-'));
  try {
    const {github} = client([{filename: 'scylla-cdc-base/src/test/Foo.java',
      status: 'renamed', previous_filename: 'scylla-cdc-base/src/main/Foo.java'}]);
    assert.equal(await prepare(github, repo, 232, join(dir, 'snapshot.json'),
      join(__dirname, '../labeler.yml')), false);
  } finally {rmSync(dir, {recursive: true, force: true});}
});

test('a successful stock action that skips the PR still requires cleanup', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'release-notes-'));
  try {
    const path = join(dir, 'snapshot.json');
    const {github} = client();
    await prepare(github, repo, 232, path, join(__dirname, '../labeler.yml'));
    // getPullRequests catches a metadata error and yields nothing; no outputs are set.
    for (const output of [undefined, '']) {
      await assert.rejects(verify(github, repo, 232, path, output), /did not report classification/);
    }
    const verification = workflow.jobs.classify.steps.find(step => step.id === 'verified');
    assert.equal(verification.env.CLASSIFIED_LABELS, '${{ steps.labeler.outputs.all-labels }}');
    assert.match(verification.with.script, /verify\(.*process\.env\.CLASSIFIED_LABELS\)/);
    const cleanup = workflow.jobs.classify.steps.at(-1);
    assert.equal(new Function('always', 'steps', `return ${cleanup.if}`)(() => true,
      {labeler: {outcome: 'success'}, verified: {outcome: 'failure'}}), true);
  } finally {rmSync(dir, {recursive: true, force: true});}
});

test('cleanup runs after skipped or failed classification and verification', () => {
  const step = workflow.jobs.classify.steps.at(-1);
  assert.equal(step.if, "always() && steps.verified.outcome != 'success'");
  for (const outcome of ['failure', 'skipped', 'cancelled', undefined]) {
    assert.equal(new Function('always', 'steps', `return ${step.if}`)(() => true,
      {verified: {outcome}}), true);
  }
  assert.equal(new Function('always', 'steps', `return ${step.if}`)(() => true,
    {verified: {outcome: 'success'}}), false);
});

test('cleanup removes only the omission label; absent labels are harmless and API errors fail', async () => {
  const script = workflow.jobs.classify.steps.at(-1).with.script;
  const run = new (Object.getPrototypeOf(async function() {}).constructor)('github', 'context', 'process', script);
  for (const status of [undefined, 404, 503]) {
    const calls = [];
    const github = {rest: {issues: {removeLabel: async request => {
      calls.push(request); if (status) throw Object.assign(new Error('cleanup failed'), {status});
    }}}};
    const promise = run(github, {repo}, {env: {PR_NUMBER: '232'}});
    if (status === 503) await assert.rejects(promise, /cleanup failed/); else await promise;
    assert.deepEqual(calls, [{...repo, issue_number: 232, name: 'omit-from-release-notes'}]);
  }
});
