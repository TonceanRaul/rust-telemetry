import * as path from 'node:path';
import { CfnOutput, Stack, StackProps } from 'aws-cdk-lib';
import { Construct } from 'constructs';
import { Analytics } from './analytics';
import { Catalog } from './catalog';
import { Compaction } from './compaction';
import { Lake } from './lake';
import { Monitoring } from './monitoring';
import { APP_SOURCE_DIR, Runtime } from './runtime';

/** Built web app; run `npm run build` in web/ before synth (CI does). */
const WEB_DIST_DIR = path.join(__dirname, '..', '..', 'web', 'dist');
import { SinkIdentity } from './sink-identity';
import { Web } from './web';

export interface RustTelemetryStackProps extends StackProps {
  readonly humanRoleArn: string;
  readonly retainData: boolean;
}

/**
 * Everything the pipeline needs in AWS, except the account-level budget (kept manual on purpose,
 * so it survives `cdk destroy`).
 *
 *   Lake          S3 bucket: private, encrypted, TLS-only, versioned, lifecycle rules
 *   Catalog       Glue database + tables with partition projection
 *   Analytics     Athena workgroup with a scan limit + saved example queries
 *   SinkIdentity  IAM role the sink runs as: PutObject on three prefixes, nothing else
 *   Runtime       VPC + ECS Fargate: Kafka, simulator, sink (desiredCount 0; deploy/fleet.ps1 up/down)
 *   Monitoring    CloudWatch dashboard, lag + upload-retry alarms, SNS e-mail (address read from SSM)
 *   Compaction    Hourly Lambda + Athena: small raw files -> Iceberg table vehicles_compacted
 *   Web           Fleet Live web app: CloudFront + S3, API Gateway (VPC link to live-api, Lambda + Athena)
 */
export class RustTelemetryStack extends Stack {
  /**
   * Declared instead of looked up: synth needs no AWS credentials (CI runs it without any) and no
   * cdk.context.json. The VPC uses the first two.
   */
  override get availabilityZones(): string[] {
    return ['a', 'b', 'c'].map((z) => `${this.region}${z}`);
  }

  constructor(scope: Construct, id: string, props: RustTelemetryStackProps) {
    super(scope, id, props);

    const lake = new Lake(this, 'Lake', { retainData: props.retainData });
    new Catalog(this, 'Catalog', { bucket: lake.bucket });
    const analytics = new Analytics(this, 'Analytics', {
      database: Catalog.DATABASE,
      queriesFile: path.join(__dirname, '..', '..', 'deploy', 'athena', '02-example-queries.sql'),
    });
    const sink = new SinkIdentity(this, 'Sink', { bucket: lake.bucket, humanRoleArn: props.humanRoleArn });

    const runtime = new Runtime(this, 'Runtime', {
      bucket: lake.bucket,
      sinkRole: sink.role,
      appSourceDir: APP_SOURCE_DIR,
    });

    const monitoring = new Monitoring(this, 'Monitoring', {
      cluster: runtime.cluster,
      sinkLogGroup: runtime.sinkLogGroup,
      alarmEmailParameter: '/rust-telemetry/alarm-email',
    });

    new Compaction(this, 'Compaction', {
      bucket: lake.bucket,
      athenaWorkgroup: analytics.workgroupName,
      alarmAction: monitoring.notify,
    });

    const web = new Web(this, 'Web', {
      vpc: runtime.vpc,
      liveApiDiscovery: runtime.liveApiDiscovery,
      liveApiSg: runtime.liveApiSg,
      liveApiPort: Runtime.LIVE_API_PORT,
      lakeBucket: lake.bucket,
      athenaWorkgroup: analytics.workgroupName,
      glueDatabase: Catalog.DATABASE,
      siteDir: WEB_DIST_DIR,
    });
    new CfnOutput(this, 'SiteUrl', { value: `https://${web.distribution.distributionDomainName}` });

    new CfnOutput(this, 'DashboardUrl', {
      value: `https://${this.region}.console.aws.amazon.com/cloudwatch/home?region=${this.region}#dashboards/dashboard/${monitoring.dashboard.dashboardName}`,
    });
    new CfnOutput(this, 'EcsCluster', { value: runtime.cluster.clusterName });
    new CfnOutput(this, 'LakeBucketName', { value: lake.bucket.bucketName });
    new CfnOutput(this, 'SinkOutputUrl', { value: `s3://${lake.bucket.bucketName}` });
    new CfnOutput(this, 'SinkRoleArn', { value: sink.role.roleArn });
    new CfnOutput(this, 'AthenaWorkgroup', { value: analytics.workgroupName });
  }
}
