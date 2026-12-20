import { Duration, Stack, Validations } from 'aws-cdk-lib';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as s3 from 'aws-cdk-lib/aws-s3';
import { Construct } from 'constructs';

export interface SinkIdentityProps {
  readonly bucket: s3.IBucket;
  /** The only principal allowed to assume the role (your login role in the new AWS experience). */
  readonly humanRoleArn: string;
}

/** Folders the sink writes to. It can write nowhere else, and it can never read, list or delete. */
const WRITE_PREFIXES = ['vehicles/', 'errors/', 'replays/'];

/** The least-privilege identity the sink runs as (role rt-sink + policy rt-sink-write). */
export class SinkIdentity extends Construct {
  public readonly role: iam.Role;

  constructor(scope: Construct, id: string, props: SinkIdentityProps) {
    super(scope, id);

    // Trust: "this account", narrowed by a condition to exactly one role ARN. Using a condition
    // instead of the role ARN as Principal keeps working if AWS ever recreates that managed role.
    const trusted = new iam.AccountPrincipal(Stack.of(this).account).withConditions({
      ArnEquals: { 'aws:PrincipalArn': props.humanRoleArn },
    });

    this.role = new iam.Role(this, 'Role', {
      roleName: 'rt-sink',
      description: 'Identity the telemetry sink runs as',
      assumedBy: trusted,
      maxSessionDuration: Duration.hours(1),
    });

    // Second trusted principal: ECS tasks (the sink on Fargate uses this role as its task role).
    // The conditions stop ECS in any OTHER account from passing this role ("confused deputy").
    const { account, region } = Stack.of(this);
    this.role.assumeRolePolicy?.addStatements(
      new iam.PolicyStatement({
        sid: 'AllowEcsTasksInThisAccount',
        actions: ['sts:AssumeRole'],
        principals: [new iam.ServicePrincipal('ecs-tasks.amazonaws.com')],
        conditions: {
          StringEquals: { 'aws:SourceAccount': account },
          ArnLike: { 'aws:SourceArn': `arn:aws:ecs:${region}:${account}:*` },
        },
      }),
    );

    const policy = new iam.ManagedPolicy(this, 'WritePolicy', {
      managedPolicyName: 'rt-sink-write',
      description: 'Sink may only write lake objects',
      statements: [
        new iam.PolicyStatement({
          sid: 'WriteLakeObjectsOnly',
          actions: ['s3:PutObject'],
          resources: WRITE_PREFIXES.map((p) => props.bucket.arnForObjects(`${p}*`)),
        }),
      ],
    });
    this.role.addManagedPolicy(policy);

    // Acknowledges the wildcard findings on THIS policy only; any other wildcard elsewhere still fails.
    Validations.of(policy).acknowledge({
      id: 'AwsSolutions-IAM5',
      reason:
        'Object keys are generated at runtime (dt/hour/offset-range), so a prefix wildcard is required. ' +
        'Scope is one action (PutObject) on three prefixes of one bucket.',
    });
  }
}
