// Copyright (C) 2026 ScyllaDB
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const yaml = require('js-yaml');

const load = path => yaml.load(readFileSync(join(__dirname, '..', path), 'utf8'));

test('release-note labeling retains the stock action and trusted configuration', () => {
  const workflow = load('workflows/label-release-notes.yml');
  assert.deepEqual(Object.keys(workflow.on), ['pull_request_target', 'workflow_dispatch']);
  assert.equal(workflow.on.workflow_dispatch.inputs['pull-request'].type, 'number');
  const job = workflow.jobs.classify;
  assert.equal(job.if, "github.event_name != 'workflow_dispatch' || github.ref == format('refs/heads/{0}', github.event.repository.default_branch)");
  assert.deepEqual(job.steps.map(({uses, run}) => ({uses, run})), [
    {uses: 'actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803', run: undefined},
    {uses: 'actions/setup-node@a0853c24544627f65ddf259abe73b1d18a591444', run: undefined},
    {uses: undefined, run: 'npm ci --ignore-scripts --prefix .github'},
    {uses: 'actions/github-script@ed597411d8f924073f98dfc5c65a23a2325f34cd', run: undefined},
    {uses: 'actions/labeler@bf12e9b00b37c5c0ca2b87b79b2daf7891dbda13', run: undefined},
    {uses: 'actions/github-script@ed597411d8f924073f98dfc5c65a23a2325f34cd', run: undefined},
    {uses: 'actions/github-script@ed597411d8f924073f98dfc5c65a23a2325f34cd', run: undefined}
  ]);
  const checkout = job.steps.find(step => step.uses?.startsWith('actions/checkout@'));
  assert.equal(checkout.with.ref, '${{ github.sha }}');
  assert.equal(checkout.with['persist-credentials'], false);
  assert.equal(checkout.with['sparse-checkout'], '.github');
  const labeler = job.steps.find(step => step.id === 'labeler');
  assert.match(labeler.uses, /^actions\/labeler@[0-9a-f]{40}$/);
  assert.equal(labeler.if, "steps.files.outputs.eligible == 'true'");
  assert.equal(job.steps.find(step => step.id === 'verified').if, "steps.labeler.outcome == 'success'");
  assert.deepEqual(labeler.with, {
    'configuration-path': '.github/labeler.yml',
    'sync-labels': true,
    'pr-number': '${{ github.event.pull_request.number || inputs.pull-request }}'
  });
  assert.deepEqual(job.permissions,
    {contents: 'read', issues: 'write', 'pull-requests': 'write'});
  const policy = load('labeler.yml');
  assert.deepEqual(Object.keys(policy), ['omit-from-release-notes']);
  assert.deepEqual(Object.keys(policy['omit-from-release-notes'][0]['changed-files'][0]),
    ['all-globs-to-all-files']);
});
