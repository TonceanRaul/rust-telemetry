import { Duration, Validations } from 'aws-cdk-lib';
import * as cw from 'aws-cdk-lib/aws-cloudwatch';
import * as cwActions from 'aws-cdk-lib/aws-cloudwatch-actions';
import * as ecs from 'aws-cdk-lib/aws-ecs';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as subs from 'aws-cdk-lib/aws-sns-subscriptions';
import * as ssm from 'aws-cdk-lib/aws-ssm';
import { Construct } from 'constructs';

export interface MonitoringProps {
  readonly cluster: ecs.ICluster;
  readonly sinkLogGroup: logs.ILogGroup;
  /**
   * SSM parameter holding the e-mail address for alarm notifications. The address is read by
   * CloudFormation at deploy time, so it is never in the repo or in the synthesized template.
   */
  readonly alarmEmailParameter: string;
}

/** Must match crates/sink/src/emf.rs. */
const NAMESPACE = 'RustTelemetry';
const SOURCE = 'ecs';

/** Lag the sink may build up: one 60 s batch at 500 events/s is ~30k, so 100k = clearly behind. */
const LAG_THRESHOLD = 100_000;

/**
 * Dashboard + alarms for the pipeline running on ECS.
 *
 * The sink publishes its metrics with CloudWatch Embedded Metric Format (one JSON log line every
 * 10 s), so no agent or sidecar is needed. Alarms treat missing data as OK, because the fleet is
 * normally stopped: no data means "not running", not "broken".
 */
export class Monitoring extends Construct {
  public readonly dashboard: cw.Dashboard;
  /** Sends an alarm to the e-mail topic. */
  public readonly notify: cw.IAlarmAction;

  constructor(scope: Construct, id: string, props: MonitoringProps) {
    super(scope, id);

    const metric = (name: string, statistic: string, label: string, unit?: cw.Unit) =>
      new cw.Metric({
        namespace: NAMESPACE,
        metricName: name,
        dimensionsMap: { Source: SOURCE },
        statistic,
        period: Duration.minutes(1),
        label,
        unit,
      });

    const lag = metric('ConsumerLag', 'Maximum', 'Consumer lag (records)');
    const rows = metric('RowsWritten', 'Sum', 'Rows written / min');
    const files = metric('FilesWritten', 'Sum', 'Files / min');
    const bytes = metric('BytesWritten', 'Sum', 'Bytes / min');
    const malformed = metric('MalformedRecords', 'Sum', 'Malformed / min');
    const retries = metric('UploadRetries', 'Sum', 'Upload retries / min');
    const paused = metric('BackpressurePaused', 'Maximum', 'Backpressure paused (0/1)');

    // ---------- Notifications ----------
    const topic = new sns.Topic(this, 'AlarmTopic', {
      topicName: 'rust-telemetry-alarms',
      displayName: 'Rust telemetry alarms',
      enforceSSL: true,
    });
    topic.addSubscription(
      new subs.EmailSubscription(ssm.StringParameter.valueForStringParameter(this, props.alarmEmailParameter)),
    );
    const notify = new cwActions.SnsAction(topic);
    this.notify = notify;

    // ---------- Alarms ----------
    const lagAlarm = new cw.Alarm(this, 'LagAlarm', {
      alarmName: 'rust-telemetry-sink-lag',
      alarmDescription:
        `Sink is falling behind Kafka: consumer lag above ${LAG_THRESHOLD} for 5 minutes. ` +
        'Check the sink logs (/rust-telemetry/sink) for upload errors or backpressure.',
      metric: lag,
      threshold: LAG_THRESHOLD,
      comparisonOperator: cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
      evaluationPeriods: 5,
      datapointsToAlarm: 5,
      treatMissingData: cw.TreatMissingData.NOT_BREACHING,
    });
    const retryAlarm = new cw.Alarm(this, 'UploadRetryAlarm', {
      alarmName: 'rust-telemetry-sink-upload-retries',
      alarmDescription: 'S3 uploads are being retried repeatedly (permissions, throttling or network).',
      metric: retries.with({ period: Duration.minutes(5) }),
      threshold: 10,
      comparisonOperator: cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
      evaluationPeriods: 1,
      treatMissingData: cw.TreatMissingData.NOT_BREACHING,
    });
    for (const a of [lagAlarm, retryAlarm]) {
      a.addAlarmAction(notify);
      a.addOkAction(notify);
    }

    // ---------- Dashboard ----------
    const ecsMetric = (name: string, service: string) =>
      new cw.Metric({
        namespace: 'AWS/ECS',
        metricName: name,
        dimensionsMap: { ClusterName: props.cluster.clusterName, ServiceName: service },
        statistic: 'Average',
        period: Duration.minutes(1),
        label: service,
      });
    const services = ['kafka', 'sink', 'simulator'];

    this.dashboard = new cw.Dashboard(this, 'Dashboard', {
      dashboardName: 'rust-telemetry',
      defaultInterval: Duration.hours(3),
    });
    this.dashboard.addWidgets(
      new cw.TextWidget({
        width: 24,
        height: 2,
        markdown:
          '# Rust telemetry pipeline (ECS)\n' +
          'Simulator → Kafka → **Rust sink** → Parquet on S3. Empty graphs = the fleet is stopped ' +
          '(`deploy/fleet.ps1 up`). Metrics come from the sink via Embedded Metric Format every 10 s.',
      }),
    );
    this.dashboard.addWidgets(
      new cw.GraphWidget({ title: 'Throughput', left: [rows], width: 8 }),
      new cw.GraphWidget({
        title: 'Consumer lag',
        left: [lag],
        leftAnnotations: [{ value: LAG_THRESHOLD, label: 'alarm', color: '#d62728' }],
        width: 8,
      }),
      new cw.GraphWidget({ title: 'S3 output', left: [files], right: [bytes], width: 8 }),
    );
    this.dashboard.addWidgets(
      new cw.GraphWidget({ title: 'Data quality and errors', left: [malformed, retries], right: [paused], width: 8 }),
      new cw.GraphWidget({
        title: 'ECS CPU %',
        left: services.map((s) => ecsMetric('CPUUtilization', s)),
        leftYAxis: { min: 0, max: 100 },
        width: 8,
      }),
      new cw.GraphWidget({
        title: 'ECS memory %',
        left: services.map((s) => ecsMetric('MemoryUtilization', s)),
        leftYAxis: { min: 0, max: 100 },
        width: 8,
      }),
    );
    this.dashboard.addWidgets(
      new cw.AlarmStatusWidget({ title: 'Alarms', alarms: [lagAlarm, retryAlarm], width: 8, height: 6 }),
      new cw.LogQueryWidget({
        title: 'Sink warnings and errors (latest 20)',
        logGroupNames: [props.sinkLogGroup.logGroupName],
        queryLines: [
          'fields @timestamp, level, fields.message, fields.error',
          'filter level in ["WARN", "ERROR"]',
          'sort @timestamp desc',
          'limit 20',
        ],
        width: 16,
        height: 6,
      }),
    );

    Validations.of(topic).acknowledge({
      id: 'AwsSolutions-SNS2',
      reason:
        'Messages are alarm state changes only. The AWS-managed SNS key cannot be used by CloudWatch alarms, ' +
        'and a customer-managed KMS key would cost $1/month in this demo.',
    });
  }
}
