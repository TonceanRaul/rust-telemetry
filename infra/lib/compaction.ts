import * as path from 'node:path';
import { Duration, RemovalPolicy, Stack, Validations } from 'aws-cdk-lib';
import * as cw from 'aws-cdk-lib/aws-cloudwatch';
import * as events from 'aws-cdk-lib/aws-events';
import * as targets from 'aws-cdk-lib/aws-events-targets';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as s3 from 'aws-cdk-lib/aws-s3';
import { Construct } from 'constructs';
import { Catalog } from './catalog';

export interface CompactionProps {
  readonly bucket: s3.IBucket;
  readonly athenaWorkgroup: string;
  /** Where to report a job that keeps failing. */
  readonly alarmAction: cw.IAlarmAction;
}

/**
 * Hourly job that rewrites each finished hour of `vehicles` (about 1,400 small files) into the
 * Iceberg table `vehicles_compacted` (one or two large files).
 *
 * EventBridge → Lambda → Athena MERGE. The role can read the raw data but not change or delete it.
 * When nothing is due, a run is a few S3 list calls and one tiny query.
 */
export class Compaction extends Construct {
  constructor(scope: Construct, id: string, props: CompactionProps) {
    super(scope, id);
    const { account, region, partition } = Stack.of(this);

    const logGroup = new logs.LogGroup(this, 'Logs', {
      logGroupName: '/rust-telemetry/compaction-lambda',
      retention: logs.RetentionDays.ONE_WEEK,
      removalPolicy: RemovalPolicy.DESTROY,
    });
    const role = new iam.Role(this, 'Role', {
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
      description: 'rust-telemetry compaction: read raw vehicles, write the compacted Iceberg table',
    });
    const allow = (sid: string, actions: string[], resources: string[], conditions?: Record<string, unknown>) =>
      role.addToPolicy(new iam.PolicyStatement({ sid, actions, resources, conditions }));
    const glue = (resource: string) => `arn:${partition}:glue:${region}:${account}:${resource}`;

    allow('OwnLogGroupOnly', ['logs:CreateLogStream', 'logs:PutLogEvents'], [`${logGroup.logGroupArn}:*`]);
    allow(
      'AthenaWorkgroup',
      ['athena:StartQueryExecution', 'athena:GetQueryExecution', 'athena:GetQueryResults'],
      [`arn:${partition}:athena:${region}:${account}:workgroup/${props.athenaWorkgroup}`],
    );
    allow(
      'GlueCatalogRead',
      ['glue:GetDatabase', 'glue:GetTable', 'glue:GetPartitions'],
      [glue('catalog'), glue(`database/${Catalog.DATABASE}`), glue(`table/${Catalog.DATABASE}/*`)],
    );
    // An Iceberg commit = pointing the Glue table at a new metadata file.
    allow(
      'IcebergCommit',
      ['glue:UpdateTable'],
      [
        glue('catalog'),
        glue(`database/${Catalog.DATABASE}`),
        glue(`table/${Catalog.DATABASE}/${Catalog.COMPACTED_TABLE}`),
      ],
    );
    const compacted = `${Catalog.COMPACTED_PREFIX}*`;
    allow('LakeRead', ['s3:GetObject'], ['vehicles/*', compacted].map((p) => props.bucket.arnForObjects(p)));
    allow('CompactedWrite', ['s3:PutObject', 's3:AbortMultipartUpload'], [props.bucket.arnForObjects(compacted)]);
    allow('LakeList', ['s3:ListBucket'], [props.bucket.bucketArn], {
      StringLike: { 's3:prefix': ['vehicles/*', compacted] },
    });
    allow('LakeBucketLocation', ['s3:GetBucketLocation'], [props.bucket.bucketArn]);

    const fn = new lambda.Function(this, 'Fn', {
      role,
      functionName: 'rust-telemetry-compaction',
      description: 'Hourly: merges small Parquet files into the Iceberg table vehicles_compacted',
      runtime: lambda.Runtime.NODEJS_26_X,
      architecture: lambda.Architecture.ARM_64,
      handler: 'index.handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '..', 'lambda', 'compaction')),
      memorySize: 256,
      timeout: Duration.minutes(15),
      retryAttempts: 0, // the next hourly run picks up whatever is left
      environment: { WORKGROUP: props.athenaWorkgroup, BUCKET: props.bucket.bucketName },
      logGroup,
    });
    new events.Rule(this, 'Hourly', {
      ruleName: 'rust-telemetry-compaction',
      description: 'Compact finished hours of the telemetry lake',
      schedule: events.Schedule.cron({ minute: '10' }),
      targets: [new targets.LambdaFunction(fn, { retryAttempts: 0 })],
    });

    const alarm = new cw.Alarm(this, 'Alarm', {
      alarmName: 'rust-telemetry-compaction-failing',
      alarmDescription: 'Compaction failed two hours in a row. See the logs in /rust-telemetry/compaction-lambda.',
      metric: fn.metricErrors({ period: Duration.hours(1), statistic: 'Sum' }),
      threshold: 1,
      comparisonOperator: cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
      evaluationPeriods: 2,
      treatMissingData: cw.TreatMissingData.NOT_BREACHING,
    });
    alarm.addAlarmAction(props.alarmAction);
    alarm.addOkAction(props.alarmAction);

    Validations.of(role).acknowledge({
      id: 'AwsSolutions-IAM5',
      reason:
        'Scoped wildcards only: log streams of its own log group, tables of the telemetry database (read), ' +
        'and objects under vehicles/ (read) and compacted/vehicles/ (read and write).',
    });
  }
}
