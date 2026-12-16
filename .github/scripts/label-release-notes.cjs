// Copyright (C) 2026 ScyllaDB
const {readFileSync, writeFileSync} = require('node:fs');
const {minimatch} = require('minimatch');
const yaml = require('js-yaml');

const LABEL = 'omit-from-release-notes';

function metadata(pr) {
  const result = {head: pr.head?.sha, base: pr.base?.sha, count: pr.changed_files};
  if (![result.head, result.base].every(sha => typeof sha === 'string' && /^[0-9a-f]{40}$/.test(sha)) ||
      !Number.isSafeInteger(result.count) || result.count < 0) {
    throw new Error('Invalid pull request file snapshot');
  }
  return result;
}

async function snapshot(github, repo, number) {
  const request = {...repo, pull_number: number};
  const before = metadata((await github.rest.pulls.get(request)).data);
  const files = await github.paginate(github.rest.pulls.listFiles, {...request, per_page: 100});
  const after = metadata((await github.rest.pulls.get(request)).data);
  if (JSON.stringify(before) !== JSON.stringify(after) || files.length !== after.count ||
      new Set(files.map(file => file.filename)).size !== files.length) {
    throw new Error('Pull request changed or its file listing is incomplete or duplicated');
  }
  const paths = files.map(file => {
    if (typeof file.filename !== 'string' || !file.filename || typeof file.status !== 'string' ||
        (file.status === 'renamed' && !file.previous_filename) ||
        (file.previous_filename !== undefined &&
          (typeof file.previous_filename !== 'string' || !file.previous_filename))) {
      throw new Error('Pull request file has an invalid current or previous filename');
    }
    return {filename: file.filename, previous_filename: file.previous_filename};
  }).sort((a, b) => a.filename.localeCompare(b.filename));
  return {...after, files: paths};
}

function eligible(files, config) {
  const rules = config[LABEL];
  const changes = rules?.[0]?.['changed-files'];
  const globs = changes?.[0]?.['all-globs-to-all-files'];
  // A future policy shape needs an explicit matching update rather than a guess.
  if (Object.keys(config).length !== 1 || !Array.isArray(rules) || rules.length !== 1 ||
      Object.keys(rules[0]).length !== 1 || !Array.isArray(changes) || changes.length !== 1 ||
      Object.keys(changes[0]).length !== 1 || !Array.isArray(globs) || !globs.length ||
      !globs.every(glob => typeof glob === 'string' && glob.length > 0)) {
    throw new Error('Unsupported omission-label policy');
  }
  return files.length > 0 && files.every(file =>
    [file.filename, file.previous_filename].filter(path => path !== undefined).every(path =>
      globs.every(glob => minimatch(path, glob, {dot: true}))));
}

async function prepare(github, repo, number, statePath, configPath) {
  const current = await snapshot(github, repo, number);
  const allowed = eligible(current.files, yaml.load(readFileSync(configPath, 'utf8')));
  writeFileSync(statePath, JSON.stringify(current));
  return allowed;
}

async function verify(github, repo, number, statePath, classifiedLabels) {
  // The stock action can warn and succeed without processing the requested PR.
  if (typeof classifiedLabels !== 'string' || !classifiedLabels) {
    throw new Error('Stock labeler did not report classification results');
  }
  const before = JSON.parse(readFileSync(statePath, 'utf8'));
  const after = await snapshot(github, repo, number);
  if (JSON.stringify(before) !== JSON.stringify(after)) {
    throw new Error('Pull request changed during omission-label classification');
  }
}

module.exports = {snapshot, eligible, prepare, verify};
