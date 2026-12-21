import * as path from 'node:path';
import { Duration, RemovalPolicy, Stack, Validations } from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Platform } from 'aws-cdk-lib/aws-ecr-assets';
import * as ecs from 'aws-cdk-lib/aws-ecs';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as sd from 'aws-cdk-lib/aws-servicediscovery';
import { Construct } from 'constructs';

export interface RuntimeProps {
  readonly bucket: s3.IBucket;
  /** Least-privilege role the sink runs as (task role). */
  readonly sinkRole: iam.IRole;
  /** Path of the Rust workspace (Docker build context). */
  readonly appSourceDir: string;
}

const TOPIC = 'telemetry.vehicles';
const NAMESPACE = 'telemetry.internal';
const KAFKA_BOOTSTRAP = `kafka.${NAMESPACE}:9092`;

/**
 * The pipeline running in AWS: Kafka, simulator and sink as ECS Fargate services.
 *
 * Cost-driven choices (see README): public subnets with no NAT gateway (tasks get public IPs but
 * security groups accept no inbound traffic from the internet), a single Kafka broker on Fargate
 * with ephemeral storage instead of MSK, and the task counts left to deploy/fleet.ps1
 * (not in the template), so deploys never start or stop the running fleet.
 */
export class Runtime extends Construct {
  public readonly cluster: ecs.Cluster;
  /** Sink logs, which also carry the EMF metric lines (see crates/sink/src/emf.rs). */
  public readonly sinkLogGroup: logs.ILogGroup;
  public readonly vpc: ec2.IVpc;
  /** live-api in Cloud Map (SRV records carry IP and port), for the API Gateway VPC link. */
  public readonly liveApiDiscovery: sd.IService;
  public readonly liveApiSg: ec2.SecurityGroup;
  public static readonly LIVE_API_PORT = 8080;

  constructor(scope: Construct, id: string, props: RuntimeProps) {
    super(scope, id);
    const region = Stack.of(this).region;

    // ---------- Network ----------
    const vpc = new ec2.Vpc(this, 'Vpc', {
      // The stack declares its AZs (no lookup); use the first two.
      availabilityZones: Stack.of(this).availabilityZones.slice(0, 2),
      natGateways: 0,
      subnetConfiguration: [{ name: 'public', subnetType: ec2.SubnetType.PUBLIC, cidrMask: 24 }],
    });
    // Free gateway endpoint: S3 uploads stay on the AWS network instead of the internet.
    vpc.addGatewayEndpoint('S3Endpoint', { service: ec2.GatewayVpcEndpointAwsService.S3 });

    this.cluster = new ecs.Cluster(this, 'Cluster', {
      vpc,
      clusterName: 'rust-telemetry',
      defaultCloudMapNamespace: { name: NAMESPACE, type: sd.NamespaceType.DNS_PRIVATE, vpc },
    });

    const kafkaSg = new ec2.SecurityGroup(this, 'KafkaSg', { vpc, description: 'Kafka broker: clients only' });
    const sinkSg = new ec2.SecurityGroup(this, 'SinkSg', { vpc, description: 'Telemetry sink: no inbound' });
    const simSg = new ec2.SecurityGroup(this, 'SimulatorSg', { vpc, description: 'Simulator: no inbound' });
    this.liveApiSg = new ec2.SecurityGroup(this, 'LiveApiSg', {
      vpc,
      description: 'live-api: inbound only from the API Gateway VPC link (added by the Web construct)',
    });
    kafkaSg.addIngressRule(sinkSg, ec2.Port.tcp(9092), 'sink to kafka');
    kafkaSg.addIngressRule(simSg, ec2.Port.tcp(9092), 'simulator to kafka');
    kafkaSg.addIngressRule(this.liveApiSg, ec2.Port.tcp(9092), 'live-api to kafka');
    // Backpressure view: live-api reads the sink's metrics (9100) and relays the demo button to the
    // sink's control API (9101). Nothing else can reach these ports.
    sinkSg.addIngressRule(this.liveApiSg, ec2.Port.tcpRange(9100, 9101), 'live-api to sink metrics + demo control');
    this.vpc = vpc;

    const logGroup = (name: string): logs.LogGroup =>
      new logs.LogGroup(this, `${name}Logs`, {
        logGroupName: `/rust-telemetry/${name.toLowerCase()}`,
        retention: logs.RetentionDays.ONE_WEEK,
        removalPolicy: RemovalPolicy.DESTROY,
      });

    // One image for both Rust binaries, built from the repo's Dockerfile and pushed to ECR by CDK.
    const appImage = ecs.ContainerImage.fromAsset(props.appSourceDir, {
      file: 'Dockerfile',
      platform: Platform.LINUX_ARM64, // Graviton: built natively on an ARM CI runner (see .github/workflows/ci.yml)
    });

    // ---------- Kafka (single KRaft broker) ----------
    const kafkaTask = new ecs.FargateTaskDefinition(this, 'KafkaTask', {
      cpu: 512,
      memoryLimitMiB: 2048,
      runtimePlatform: { cpuArchitecture: ecs.CpuArchitecture.ARM64, operatingSystemFamily: ecs.OperatingSystemFamily.LINUX },
    });
    const kafkaImage = ecs.ContainerImage.fromRegistry('confluentinc/cp-kafka:7.6.1');
    const kafkaLogs = logGroup('Kafka');
    const broker = kafkaTask.addContainer('kafka', {
      image: kafkaImage,
      essential: true,
      portMappings: [{ containerPort: 9092 }],
      environment: {
        KAFKA_NODE_ID: '1',
        KAFKA_PROCESS_ROLES: 'broker,controller',
        CLUSTER_ID: 'UnVzdFRlbGVtZXRyeTAxMg',
        // PLAINTEXT: for other tasks, via the Cloud Map DNS name. LOCAL: for containers in this
        // task (topic init, health check, broker itself), so they never depend on DNS registration.
        KAFKA_LISTENERS: 'PLAINTEXT://0.0.0.0:9092,LOCAL://localhost:29092,CONTROLLER://localhost:29093',
        KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT://${KAFKA_BOOTSTRAP},LOCAL://localhost:29092`,
        KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,LOCAL:PLAINTEXT',
        KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
        KAFKA_CONTROLLER_QUORUM_VOTERS: '1@localhost:29093',
        KAFKA_INTER_BROKER_LISTENER_NAME: 'LOCAL',
        KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
        KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
        KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
        KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
        KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false',
        KAFKA_HEAP_OPTS: '-Xms512m -Xmx1g',
      },
      healthCheck: {
        command: ['CMD-SHELL', 'kafka-broker-api-versions --bootstrap-server localhost:29092 > /dev/null 2>&1 || exit 1'],
        interval: Duration.seconds(15),
        timeout: Duration.seconds(10),
        startPeriod: Duration.seconds(60),
        retries: 5,
      },
      logging: ecs.LogDrivers.awsLogs({ streamPrefix: 'kafka', logGroup: kafkaLogs }),
    });
    // Creates the topic once the broker is healthy, then exits (non-essential).
    const topicInit = kafkaTask.addContainer('topic-init', {
      image: kafkaImage,
      essential: false,
      entryPoint: ['bash', '-c'],
      command: [
        `for i in $(seq 1 30); do kafka-topics --bootstrap-server localhost:29092 --create --if-not-exists ` +
          `--topic ${TOPIC} --partitions 6 --replication-factor 1 --config retention.ms=86400000 && exit 0; sleep 5; done; exit 1`,
      ],
      environment: { KAFKA_HEAP_OPTS: '-Xmx256m' },
      logging: ecs.LogDrivers.awsLogs({ streamPrefix: 'topic-init', logGroup: kafkaLogs }),
    });
    topicInit.addContainerDependencies({ container: broker, condition: ecs.ContainerDependencyCondition.HEALTHY });

    new ecs.FargateService(this, 'KafkaService', {
      cluster: this.cluster,
      serviceName: 'kafka',
      taskDefinition: kafkaTask,
      // No desiredCount: CloudFormation then keeps the current count on every update, so deploys
      // never start or stop the fleet; deploy/fleet.ps1 owns it. (Creating the stack from scratch
      // starts 1 task per service: run `fleet.ps1 down` afterwards.)
      assignPublicIp: true, // needed to pull the image without a NAT gateway; SG blocks inbound
      securityGroups: [kafkaSg],
      // Never run two brokers with the same node id: stop the old task before starting a new one.
      minHealthyPercent: 0,
      maxHealthyPercent: 100,
      circuitBreaker: { enable: true, rollback: true },
      cloudMapOptions: { name: 'kafka', dnsRecordType: sd.DnsRecordType.A, dnsTtl: Duration.seconds(10) },
    });

    // ---------- Sink ----------
    this.sinkLogGroup = logGroup('Sink');
    const sinkTask = new ecs.FargateTaskDefinition(this, 'SinkTask', {
      cpu: 512,
      memoryLimitMiB: 1024,
      taskRole: props.sinkRole, // the only AWS permission it has: PutObject on the lake prefixes
      runtimePlatform: { cpuArchitecture: ecs.CpuArchitecture.ARM64, operatingSystemFamily: ecs.OperatingSystemFamily.LINUX },
    });
    sinkTask.addContainer('sink', {
      image: appImage,
      command: ['sink', 'run'],
      essential: true,
      environment: {
        KAFKA_BROKERS: KAFKA_BOOTSTRAP,
        TOPIC,
        GROUP_ID: 'telemetry-sink',
        SOURCE_ID: 'ecs', // file-name tag: never collides with files written by a local run
        OUTPUT_URL: `s3://${props.bucket.bucketName}`,
        AWS_REGION: region,
        MAX_BATCH_AGE_SECS: '60',
        LOG_FORMAT: 'json',
        RUST_LOG: 'info',
        EMF_METRICS: 'true', // one CloudWatch metrics line every 10 s (namespace RustTelemetry)
        // Demo control API for the web app's slow-storage button (only live-api may connect).
        // During a demo: 3 s per upload (a batch is 2 files, so ~6 s per batch) and 500-record
        // batches (~1 batch/s at 500 events/s), so 4 upload slots can't keep up: the queue fills,
        // the sink pauses, a slot frees, it resumes, and so on. Ends by itself after 2 minutes.
        CONTROL_ADDR: '0.0.0.0:9101',
        DEMO_UPLOAD_DELAY_MS: '3000',
        DEMO_BATCH_RECORDS: '500',
        DEMO_MAX_SECS: '120',
      },
      // Time for the graceful drain (seal, upload, commit) after SIGTERM; must exceed DRAIN_TIMEOUT_SECS.
      stopTimeout: Duration.seconds(60),
      logging: ecs.LogDrivers.awsLogs({ streamPrefix: 'sink', logGroup: this.sinkLogGroup }),
    });
    new ecs.FargateService(this, 'SinkService', {
      cluster: this.cluster,
      serviceName: 'sink',
      taskDefinition: sinkTask,
      // desiredCount omitted on purpose (see KafkaService).
      assignPublicIp: true,
      securityGroups: [sinkSg],
      minHealthyPercent: 0,
      circuitBreaker: { enable: true, rollback: true },
      // sink.telemetry.internal: how live-api finds the sink's metrics and demo control API.
      cloudMapOptions: { name: 'sink', dnsRecordType: sd.DnsRecordType.A, dnsTtl: Duration.seconds(10) },
    });

    // ---------- Simulator ----------
    const simTask = new ecs.FargateTaskDefinition(this, 'SimulatorTask', {
      cpu: 256,
      memoryLimitMiB: 512,
      runtimePlatform: { cpuArchitecture: ecs.CpuArchitecture.ARM64, operatingSystemFamily: ecs.OperatingSystemFamily.LINUX },
    });
    simTask.addContainer('simulator', {
      image: appImage,
      command: ['simulator'],
      essential: true,
      environment: {
        KAFKA_BROKERS: KAFKA_BOOTSTRAP,
        TOPIC,
        VEHICLES: '500',
        RATE: '500',
        MALFORMED_PCT: '0.2',
        LATE_PCT: '1',
        DUPLICATE_PCT: '0.5',
      },
      logging: ecs.LogDrivers.awsLogs({ streamPrefix: 'simulator', logGroup: logGroup('Simulator') }),
    });
    new ecs.FargateService(this, 'SimulatorService', {
      cluster: this.cluster,
      serviceName: 'simulator',
      taskDefinition: simTask,
      // desiredCount omitted on purpose (see KafkaService).
      assignPublicIp: true,
      securityGroups: [simSg],
      minHealthyPercent: 0,
      circuitBreaker: { enable: true, rollback: true },
    });

    // ---------- live-api (second consumer group: latest state per vehicle, for the web map) ----------
    const liveTask = new ecs.FargateTaskDefinition(this, 'LiveApiTask', {
      cpu: 256,
      memoryLimitMiB: 512,
      runtimePlatform: { cpuArchitecture: ecs.CpuArchitecture.ARM64, operatingSystemFamily: ecs.OperatingSystemFamily.LINUX },
    });
    liveTask.addContainer('live-api', {
      image: appImage,
      command: ['live-api'],
      essential: true,
      portMappings: [{ containerPort: Runtime.LIVE_API_PORT }],
      environment: {
        KAFKA_BROKERS: KAFKA_BOOTSTRAP,
        TOPIC,
        GROUP_ID: 'live-api',
        SINK_METRICS_URL: `http://sink.${NAMESPACE}:9100/metrics`,
        SINK_CONTROL_URL: `http://sink.${NAMESPACE}:9101`,
        LOG_FORMAT: 'json',
        RUST_LOG: 'info',
      },
      logging: ecs.LogDrivers.awsLogs({ streamPrefix: 'live-api', logGroup: logGroup('LiveApi') }),
    });
    const liveService = new ecs.FargateService(this, 'LiveApiService', {
      cluster: this.cluster,
      serviceName: 'live-api',
      taskDefinition: liveTask,
      // desiredCount omitted on purpose (see KafkaService).
      assignPublicIp: true,
      securityGroups: [this.liveApiSg],
      minHealthyPercent: 0,
      circuitBreaker: { enable: true, rollback: true },
      // SRV (not A) records: API Gateway's Cloud Map integration needs the port as well as the IP.
      cloudMapOptions: {
        name: 'live-api',
        dnsRecordType: sd.DnsRecordType.SRV,
        dnsTtl: Duration.seconds(10),
        containerPort: Runtime.LIVE_API_PORT,
      },
    });
    this.liveApiDiscovery = liveService.cloudMapService!;

    // ---------- Reviewed cdk-nag findings ----------
    Validations.of(vpc).acknowledge({
      id: 'AwsSolutions-VPC7',
      reason: 'VPC flow logs add CloudWatch cost; no inbound traffic is allowed and this is a demo environment.',
    });
    Validations.of(this.cluster).acknowledge({
      id: 'AwsSolutions-ECS4',
      reason: 'Container Insights is billed per metric; service logs and app metrics cover this demo.',
    });
    for (const td of [kafkaTask, sinkTask, simTask, liveTask]) {
      Validations.of(td).acknowledge({
        id: 'AwsSolutions-ECS2',
        reason: 'Environment variables hold non-secret configuration only (no credentials).',
      });
      Validations.of(td).acknowledge({
        id: 'AwsSolutions-IAM5',
        reason: 'CDK-generated execution role: ecr:GetAuthorizationToken and log stream actions require wildcards.',
      });
    }
  }
}

/** Repo root relative to infra/lib (the Rust workspace with the Dockerfile). */
export const APP_SOURCE_DIR = path.join(__dirname, '..', '..');
