// Copyright (C) 2026 ScyllaDB
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const {spawnSync} = require('node:child_process');
const yaml = require('js-yaml');

const root = join(__dirname, '../..');
const load = path => yaml.load(readFileSync(join(root, path), 'utf8'));
const workflows = ['release', 'release-dry-run'].map(name =>
  load(`.github/workflows/${name}.yml`));
const releasePR = load('.github/workflows/release-pr.yml');
const validation = load('.github/actions/release-validate/action.yml');
const preparation = load('.github/actions/release-prepare/action.yml');
const action = (job, name) => job.steps.find(step =>
  step.uses === `./.github/actions/${name}`);
const expanded = job => job.steps.flatMap(step => step.uses?.startsWith('./')
  ? load(`${step.uses}/action.yml`).runs.steps : [step]);

test('release entry points expose only their applicable inputs and steps', () => {
  const [release, dryRun] = workflows;
  assert.deepEqual(release.on.push, {branches: ['master'], paths: ['pom.xml']});
  assert.deepEqual(Object.keys(release.on), ['push', 'workflow_dispatch']);
  assert.deepEqual(Object.keys(dryRun.on), ['workflow_dispatch']);
  assert.deepEqual(Object.keys(release.on.workflow_dispatch.inputs), ['pr']);
  assert.equal(release.on.workflow_dispatch.inputs.pr.required, true);
  assert.deepEqual(Object.keys(dryRun.on.workflow_dispatch.inputs),
    ['target-tag', 'release-version']);

  const drySteps = Object.values(dryRun.jobs).flatMap(expanded);
  const drySource = JSON.stringify(drySteps);
  for (const irrelevant of ['github-release', 'git push',
    'action-send-mail', 'gh issue create', 'EMAIL_USERNAME', 'EMAIL_PASSWORD']) {
    assert.ok(!drySource.includes(irrelevant), irrelevant);
  }
  assert.ok(drySteps.some(step => step.run?.endsWith(' ci-release-dry-run')));
  assert.ok(!expanded(release.jobs.release).some(step =>
    step.run?.endsWith(' ci-release-dry-run')));
  assert.ok(expanded(release.jobs.release).some(step => step.run?.endsWith(' ci-release')));
  assert.equal(dryRun.jobs.release.steps.find(step =>
    step.name === 'Sign and verify staged assets').if, "inputs.target-tag == 'master'");
  for (const name of ['Push signed release tag', 'Sign and verify GitHub assets',
    'Create GitHub Release']) {
    assert.equal(release.jobs.release.steps.find(step => step.name === name).if, undefined, name);
  }
  for (const workflow of workflows) {
    assert.ok(!JSON.stringify(workflow).includes('inputs.dry-run'));
  }
});

test('project tests are mandatory in unsigned validation', () => {
  const [, dryRun] = workflows;
  const checks = releasePR.jobs.checks.steps.find(step =>
    step.name === 'Test and build without release credentials');
  assert.match(checks.run, /-Prelease -Dgpg.skip=true verify$/);
  assert.ok(!checks.if);
  assert.ok(!checks.env);
  assert.ok(!JSON.stringify(releasePR).includes('skipTests'));
  assert.ok(!Object.hasOwn(action(dryRun.jobs.validate, 'release-validate').with,
    'skip-tests'));
  assert.equal(validation.inputs['skip-tests'].default, 'false');
  const build = validation.runs.steps.find(step =>
    step.name === 'Validate target without release credentials');
  assert.equal(build.env.RELEASE_SKIP_TESTS, '${{ inputs.skip-tests }}');
  assert.match(build.run, /-Prelease -Dgpg.skip=true verify/);
  assert.ok(!build.if);
});

const maven = job => job.steps.filter(step =>
  step.uses?.startsWith('actions/upload-artifact@') && step.with.path.includes('release-logs'));

test('both entry points share preparation across the approval boundary', () => {
  const [published, dryRun] = workflows;
  for (const [workflow, gate] of [[published, 'handoff'], [dryRun, 'validate']]) {
    const {[gate]: before, release} = workflow.jobs;
    assert.equal(before.permissions.contents, 'read');
    assert.ok(!Object.values(before.permissions).includes('write'));
    assert.ok(!before.environment);
    assert.ok(!JSON.stringify(before).includes('secrets.'));
    assert.equal(release.needs, gate);
    assert.equal(release.environment, 'release');
    assert.deepEqual(release.concurrency,
      {group: 'cdc-release', 'cancel-in-progress': false, queue: 'max'});
    const prepare = action(release, 'release-prepare');
    assert.equal(prepare.with['signing-private-key'], '${{ secrets.GPG_PRIVATE_KEY }}');
    assert.equal(prepare.with['signing-passphrase'], '${{ secrets.GPG_PASSPHRASE }}');
    assert.equal(prepare.with['sonatype-token-username'], '${{ secrets.SONATYPE_TOKEN_USERNAME }}');
    assert.equal(prepare.with['sonatype-token-password'], '${{ secrets.SONATYPE_TOKEN_PASSWORD }}');
    for (const job of [before, release]) {
      assert.equal(job.steps[0].with.ref, '${{ github.sha }}');
      assert.equal(job.steps[0].with['persist-credentials'], false);
    }
    for (const job of gate === 'validate' ? [before, release] : [release]) {
      assert.deepEqual(maven(job).map(step => step.with.path),
        ['${{ runner.temp }}/release-logs/stdout.log', '${{ runner.temp }}/release-logs/stderr.log']);
      assert.ok(maven(job).every(step => step.if === 'always()'));
    }
  }
  const {validate, release} = dryRun.jobs;
  assert.equal(validate.outputs['target-sha'], '${{ steps.target.outputs.target-sha }}');
  const validateCall = action(validate, 'release-validate');
  assert.equal(validateCall.id, 'target');
  assert.equal(validateCall.with['target-tag'], '${{ inputs.target-tag }}');
  assert.equal(validateCall.with['release-version'], '${{ inputs.release-version }}');
  const prepare = action(release, 'release-prepare');
  assert.equal(prepare.with['target-sha'], '${{ needs.validate.outputs.target-sha }}');
  assert.equal(prepare.with['target-tag'], '${{ inputs.target-tag }}');
  assert.equal(prepare.with['release-version'], '${{ inputs.release-version }}');
  for (const job of Object.values(dryRun.jobs)) {
    assert.deepEqual(job.permissions, {contents: 'read', issues: 'read'});
  }
  assert.equal(validation.outputs['target-sha'].value, '${{ steps.target.outputs.sha }}');
});

test('publication uses only the merged and validated release pull request', () => {
  const {handoff, release} = workflows[0].jobs;
  assert.deepEqual(handoff.permissions, {actions: 'read', contents: 'read', 'pull-requests': 'read'});
  assert.equal(handoff.outputs.release, '${{ steps.landing.outputs.release }}');
  assert.equal(release.if, "needs.handoff.outputs.release == 'true'");
  const prepare = action(release, 'release-prepare');
  assert.equal(prepare.with['target-tag'], 'release-pr');
  assert.equal(prepare.with['target-sha'], '${{ steps.landed.outputs.base }}');
  assert.equal(prepare.with['release-version'], '${{ steps.landed.outputs.version }}');
  const pushes = expanded(release).filter(step => step.run?.includes('git push'));
  assert.equal(pushes.length, 1);
  assert.match(pushes[0].run, /^gh auth setup-git\ngit push origin "refs\/tags\/scylla-cdc-\$VERSION"\n$/);
});

test('release pull requests are checked on their exact head without credentials', () => {
  assert.deepEqual(Object.keys(releasePR.on), ['pull_request']);
  assert.deepEqual(releasePR.permissions, {contents: 'read', issues: 'read'});
  const {candidate, checks, validation: gate} = releasePR.jobs;
  assert.equal(candidate.steps[0].with.ref, '${{ github.event.pull_request.base.sha }}');
  assert.equal(checks.steps[0].with.ref, '${{ needs.candidate.outputs.target }}');
  assert.deepEqual(gate.needs, Object.keys(releasePR.jobs).filter(name => name !== 'validation'));
  for (const result of Object.values(gate.steps[0].env)) {
    assert.match(result, /^\$\{\{ needs\.[a-z-]+\.result \}\}$/);
  }
  assert.equal(Object.keys(gate.steps[0].env).length, gate.needs.length);
  for (const job of Object.values(releasePR.jobs)) {
    assert.ok(!job.environment);
    assert.ok(!JSON.stringify(job).includes('secrets'));
  }
});

test('recovery is saved before upload and retained even when publication fails', () => {
  const save = preparation.runs.steps.findIndex(step =>
    step.name === 'Save prepared release recovery before publication');
  const verify = preparation.runs.steps.findIndex(step =>
    step.name === 'Verify prepared release commits and tag with public key only');
  assert.ok(save > verify);
  assert.equal(preparation.runs.steps[save].run,
    'python3 "$RELEASE_SIGNING_HELPER" bundle-prepared "$RUNNER_TEMP/release-recovery"');
  assert.ok(!preparation.runs.steps[save].env);
  for (const workflow of workflows) {
    const steps = workflow.jobs.release.steps;
    const archives = steps.filter(step => step.uses?.startsWith('actions/upload-artifact@')
      && step.with.name.startsWith('release-'));
    assert.equal(archives.length, 2);
    for (const step of archives) {
      assert.equal(step.if, 'always()');
      assert.equal(step.with['retention-days'], 7);
      assert.ok(step.with.name.endsWith('${{ github.run_attempt }}'));
    }
    assert.ok(archives[0].with.path.includes('release-recovery/'));
    assert.ok(steps.indexOf(archives[0]) > steps.findIndex(step =>
      step.uses === './.github/actions/release-prepare'));
    assert.ok(steps.indexOf(archives[0]) < steps.findIndex(step =>
      step.name.startsWith('Perform release')));
    assert.ok(archives[1].with.path.includes('scylla-cdc-replicator/target/fat-jar/*.jar*'));
    assert.ok(!archives[1].with.path.includes('release.properties'));
  }
});

test('shared actions use pinned dependencies and valid bash without shell input interpolation', () => {
  for (const composite of [validation, preparation]) {
    assert.equal(composite.runs.using, 'composite');
    for (const step of composite.runs.steps) {
      if (step.uses) assert.match(step.uses, /@[0-9a-f]{40}$/);
      if (step.run) {
        assert.equal(step.shell, 'bash');
        assert.ok(!step.run.includes('${{'), step.name);
        const parsed = spawnSync('bash', ['-n'],
          {input: step.run, encoding: 'utf8', timeout: 10000});
        assert.equal(parsed.status, 0, `${step.name}: ${parsed.stderr}`);
      }
    }
  }
  const steps = preparation.runs.steps;
  const position = name => steps.findIndex(step => step.name === name);
  assert.ok(position('Checkout validated target') <
    position('Check release credential safety before importing credentials'));
  assert.ok(position('Check release credential safety before importing credentials') <
    position('Check publishing credentials before signing preparation'));
  assert.ok(position('Check publishing credentials before signing preparation') <
    position('Prepare release'));
  const prepare = steps.find(step => step.name === 'Prepare release');
  assert.equal(prepare.env.RELEASE_GPG_PRIVATE_KEY, '${{ inputs.signing-private-key }}');
  assert.equal(prepare.env.MAVEN_GPG_PASSPHRASE, '${{ inputs.signing-passphrase }}');
  assert.equal(prepare.env.RELEASE_TARGET_TAG, '${{ inputs.target-tag }}');
  for (const composite of [validation, preparation]) {
    const select = composite.runs.steps.find(step =>
      ['Record validated commit', 'Checkout validated target'].includes(step.name));
    assert.equal(select.env.RELEASE_WORKFLOW_COMMIT, '${{ github.sha }}');
    assert.match(select.run, /git merge-base --is-ancestor/);
  }
});
