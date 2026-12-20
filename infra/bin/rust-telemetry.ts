#!/usr/bin/env node
import { App, Tags, Validations } from 'aws-cdk-lib';
import { AwsSolutionsChecks } from 'cdk-nag';
import { CiStack } from '../lib/ci-stack';
import { RustTelemetryStack } from '../lib/rust-telemetry-stack';

const app = new App();

const ctx = (key: string): string => {
  const v: unknown = app.node.tryGetContext(key);
  if (v === undefined || v === null || v === '') {
    throw new Error(`Missing context value '${key}' (set it in cdk.json or pass -c ${key}=...)`);
  }
  return String(v);
};

// The account ID is not committed: it comes from -c account=... or, normally, from the
// credentials the CLI runs with (CDK sets CDK_DEFAULT_ACCOUNT from your login or the CI role).
const account: unknown = app.node.tryGetContext('account') ?? process.env.CDK_DEFAULT_ACCOUNT;
if (typeof account !== 'string' || !/^\d{12}$/.test(account)) {
  throw new Error('Unknown AWS account: log in first (aws login --profile rust-telemetry) or pass -c account=...');
}
// The role people sign in with in this project (new AWS experience); override with -c humanRoleArn=...
const humanRoleArn: string =
  app.node.tryGetContext('humanRoleArn') ?? `arn:aws:iam::${account}:role/managed/AccountFullAccessRole`;

new RustTelemetryStack(app, 'RustTelemetry', {
  // Explicit environment: this project lives in exactly one account and Region.
  env: { account, region: ctx('region') },
  description: 'Rust telemetry pipeline: S3 data lake, Glue catalog, Athena, sink IAM role',
  humanRoleArn,
  // Context values from -c arrive as strings: only an explicit "false" turns retention off.
  retainData: String(app.node.tryGetContext('retainData')) !== 'false',
});

// GitHub Actions deploy identity (OIDC). Deployed by hand, once; never by the pipeline itself.
new CiStack(app, 'RustTelemetryCi', {
  env: { account, region: ctx('region') },
  description: 'GitHub Actions OIDC provider and deploy role for rust-telemetry',
  githubRepo: ctx('githubRepo'),
  githubSubjectPrefix: ctx('githubSubjectPrefix'),
  githubEnvironment: 'production',
});

Tags.of(app).add('project', 'rust-telemetry');
Tags.of(app).add('managed-by', 'cdk');

// Security/best-practice rules run on every synth; findings fail the synth unless fixed or
// explicitly acknowledged with a written reason (see Validations.of(...).acknowledge in lib/).
Validations.of(app).addPlugins(new AwsSolutionsChecks(app, { verbose: true }));
