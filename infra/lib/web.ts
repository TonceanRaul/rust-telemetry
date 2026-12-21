import * as path from 'node:path';
import { Duration, RemovalPolicy, Stack, Validations } from 'aws-cdk-lib';
import * as apigwv2 from 'aws-cdk-lib/aws-apigatewayv2';
import * as integrations from 'aws-cdk-lib/aws-apigatewayv2-integrations';
import * as cloudfront from 'aws-cdk-lib/aws-cloudfront';
import * as origins from 'aws-cdk-lib/aws-cloudfront-origins';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as s3deploy from 'aws-cdk-lib/aws-s3-deployment';
import * as sd from 'aws-cdk-lib/aws-servicediscovery';
import { Construct } from 'constructs';

export interface WebProps {
  readonly vpc: ec2.IVpc;
  readonly liveApiDiscovery: sd.IService;
  readonly liveApiSg: ec2.SecurityGroup;
  readonly liveApiPort: number;
  readonly lakeBucket: s3.IBucket;
  readonly athenaWorkgroup: string;
  readonly glueDatabase: string;
  /** Built web app (web/dist). */
  readonly siteDir: string;
}

/**
 * The "Fleet Live" web app.
 *
 *   browser ── CloudFront ─┬─ /*              S3 (private bucket, Origin Access Control)
 *                          ├─ /api/history/*  API Gateway ── Lambda ── Athena ── S3 lake
 *                          └─ /api/*          API Gateway ── VPC link ── live-api (ECS, Cloud Map)
 *
 * No load balancer: API Gateway reaches the Fargate task through a VPC link and Cloud Map, so the
 * idle cost is zero. CloudFront caches /api/* for 1 s and history for 5 min, so the number of
 * viewers does not drive load or Athena cost.
 */
export class Web extends Construct {
  public readonly distribution: cloudfront.Distribution;
  public readonly api: apigwv2.HttpApi;

  constructor(scope: Construct, id: string, props: WebProps) {
    super(scope, id);
    const { account, region, partition } = Stack.of(this);

    // ---------- History: Lambda running fixed Athena queries ----------
    const historyLogs = new logs.LogGroup(this, 'HistoryLogs', {
      logGroupName: '/rust-telemetry/history-lambda',
      retention: logs.RetentionDays.ONE_WEEK,
      removalPolicy: RemovalPolicy.DESTROY,
    });
    // Own role instead of AWSLambdaBasicExecutionRole (which may write to any log group).
    const historyRole = new iam.Role(this, 'HistoryRole', {
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
      description: 'rust-telemetry history Lambda: Athena in one workgroup, read the vehicles data',
    });
    historyRole.addToPolicy(
      new iam.PolicyStatement({
        sid: 'OwnLogGroupOnly',
        actions: ['logs:CreateLogStream', 'logs:PutLogEvents'],
        resources: [`${historyLogs.logGroupArn}:*`],
      }),
    );
    const historyFn = new lambda.Function(this, 'HistoryFn', {
      role: historyRole,
      functionName: 'rust-telemetry-history',
      description: 'Fixed Athena queries over the data lake for the web History tab',
      runtime: lambda.Runtime.NODEJS_26_X,
      architecture: lambda.Architecture.ARM_64,
      handler: 'index.handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '..', 'lambda', 'history')),
      memorySize: 256,
      timeout: Duration.seconds(28),
      environment: { WORKGROUP: props.athenaWorkgroup },
      logGroup: historyLogs,
    });
    // Least privilege: run queries in one workgroup, read one Glue database, read the vehicles data.
    historyFn.addToRolePolicy(
      new iam.PolicyStatement({
        sid: 'AthenaWorkgroup',
        actions: ['athena:StartQueryExecution', 'athena:GetQueryExecution', 'athena:GetQueryResults'],
        resources: [`arn:${partition}:athena:${region}:${account}:workgroup/${props.athenaWorkgroup}`],
      }),
    );
    historyFn.addToRolePolicy(
      new iam.PolicyStatement({
        sid: 'GlueCatalogRead',
        actions: ['glue:GetDatabase', 'glue:GetTable', 'glue:GetPartitions'],
        resources: [
          `arn:${partition}:glue:${region}:${account}:catalog`,
          `arn:${partition}:glue:${region}:${account}:database/${props.glueDatabase}`,
          `arn:${partition}:glue:${region}:${account}:table/${props.glueDatabase}/*`,
        ],
      }),
    );
    historyFn.addToRolePolicy(
      new iam.PolicyStatement({
        sid: 'LakeReadVehicles',
        actions: ['s3:GetObject'],
        resources: [props.lakeBucket.arnForObjects('vehicles/*')],
      }),
    );
    historyFn.addToRolePolicy(
      new iam.PolicyStatement({
        sid: 'LakeListVehicles',
        actions: ['s3:ListBucket'],
        resources: [props.lakeBucket.bucketArn],
        conditions: { StringLike: { 's3:prefix': ['vehicles/*', 'vehicles/'] } },
      }),
    );
    historyFn.addToRolePolicy(
      new iam.PolicyStatement({
        sid: 'LakeBucketLocation',
        actions: ['s3:GetBucketLocation'],
        resources: [props.lakeBucket.bucketArn],
      }),
    );

    // ---------- HTTP API ----------
    const linkSg = new ec2.SecurityGroup(this, 'VpcLinkSg', {
      vpc: props.vpc,
      description: 'API Gateway VPC link to live-api',
      allowAllOutbound: false,
    });
    linkSg.addEgressRule(props.liveApiSg, ec2.Port.tcp(props.liveApiPort), 'vpc link to live-api');
    props.liveApiSg.addIngressRule(linkSg, ec2.Port.tcp(props.liveApiPort), 'vpc link to live-api');
    const vpcLink = new apigwv2.VpcLink(this, 'VpcLink', {
      vpc: props.vpc,
      subnets: { subnetType: ec2.SubnetType.PUBLIC },
      securityGroups: [linkSg],
    });

    this.api = new apigwv2.HttpApi(this, 'Api', {
      apiName: 'rust-telemetry-web',
      description: 'Fleet Live: live vehicle state (VPC link) and lake history (Lambda)',
      createDefaultStage: false,
    });
    this.api.addRoutes({
      path: '/api/{proxy+}',
      methods: [apigwv2.HttpMethod.GET],
      integration: new integrations.HttpServiceDiscoveryIntegration('LiveApi', props.liveApiDiscovery, { vpcLink }),
    });
    // The backpressure demo button (live-api enforces the 2-minute length and the cooldown).
    this.api.addRoutes({
      path: '/api/demo/slow-storage',
      methods: [apigwv2.HttpMethod.POST],
      integration: new integrations.HttpServiceDiscoveryIntegration('LiveApiDemo', props.liveApiDiscovery, { vpcLink }),
    });
    this.api.addRoutes({
      path: '/api/history/{view}',
      methods: [apigwv2.HttpMethod.GET],
      integration: new integrations.HttpLambdaIntegration('History', historyFn),
    });

    const accessLogs = new logs.LogGroup(this, 'ApiAccessLogs', {
      logGroupName: '/rust-telemetry/api-access',
      retention: logs.RetentionDays.ONE_WEEK,
      removalPolicy: RemovalPolicy.DESTROY,
    });
    const stage = new apigwv2.HttpStage(this, 'Stage', {
      httpApi: this.api,
      stageName: '$default',
      autoDeploy: true,
      // Public endpoint: cap the request rate so nobody can run up the bill.
      throttle: { rateLimit: 20, burstLimit: 40 },
    });
    (stage.node.defaultChild as apigwv2.CfnStage).accessLogSettings = {
      destinationArn: accessLogs.logGroupArn,
      format: JSON.stringify({
        requestId: '$context.requestId',
        ip: '$context.identity.sourceIp',
        time: '$context.requestTime',
        method: '$context.httpMethod',
        path: '$context.path',
        status: '$context.status',
        latencyMs: '$context.responseLatency',
        integrationError: '$context.integrationErrorMessage',
      }),
    };

    // ---------- Site bucket + CloudFront ----------
    const siteBucket = new s3.Bucket(this, 'SiteBucket', {
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      encryption: s3.BucketEncryption.S3_MANAGED,
      enforceSSL: true,
      // Only build output lives here, rebuilt on every deploy.
      removalPolicy: RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
    });

    const apiOrigin = new origins.HttpOrigin(`${this.api.apiId}.execute-api.${region}.${Stack.of(this).urlSuffix}`, {
      protocolPolicy: cloudfront.OriginProtocolPolicy.HTTPS_ONLY,
    });
    const cachePolicy = (name: string, ttl: Duration) =>
      new cloudfront.CachePolicy(this, `${name}Cache`, {
        cachePolicyName: `rust-telemetry-${name.toLowerCase()}`,
        defaultTtl: ttl,
        minTtl: Duration.seconds(0),
        maxTtl: ttl,
        enableAcceptEncodingGzip: true,
        enableAcceptEncodingBrotli: true,
      });
    const headers = new cloudfront.ResponseHeadersPolicy(this, 'SecurityHeaders', {
      responseHeadersPolicyName: 'rust-telemetry-security-headers',
      securityHeadersBehavior: {
        contentSecurityPolicy: {
          override: true,
          contentSecurityPolicy: [
            "default-src 'self'",
            "script-src 'self'",
            "style-src 'self' 'unsafe-inline'", // Leaflet positions tiles with inline styles
            "img-src 'self' data: https://tile.openstreetmap.org",
            "connect-src 'self'",
            "frame-ancestors 'none'",
            "base-uri 'self'",
            "form-action 'none'",
          ].join('; '),
        },
        strictTransportSecurity: { override: true, accessControlMaxAge: Duration.days(365), includeSubdomains: true },
        contentTypeOptions: { override: true },
        frameOptions: { override: true, frameOption: cloudfront.HeadersFrameOption.DENY },
        referrerPolicy: { override: true, referrerPolicy: cloudfront.HeadersReferrerPolicy.STRICT_ORIGIN_WHEN_CROSS_ORIGIN },
      },
    });
    const apiBehavior = (ttl: Duration, name: string): cloudfront.BehaviorOptions => ({
      origin: apiOrigin,
      viewerProtocolPolicy: cloudfront.ViewerProtocolPolicy.REDIRECT_TO_HTTPS,
      allowedMethods: cloudfront.AllowedMethods.ALLOW_GET_HEAD,
      cachePolicy: cachePolicy(name, ttl),
      responseHeadersPolicy: headers,
      compress: true,
    });

    this.distribution = new cloudfront.Distribution(this, 'Distribution', {
      comment: 'Fleet Live (rust-telemetry)',
      defaultRootObject: 'index.html',
      priceClass: cloudfront.PriceClass.PRICE_CLASS_100,
      httpVersion: cloudfront.HttpVersion.HTTP2_AND_3,
      defaultBehavior: {
        origin: origins.S3BucketOrigin.withOriginAccessControl(siteBucket),
        viewerProtocolPolicy: cloudfront.ViewerProtocolPolicy.REDIRECT_TO_HTTPS,
        cachePolicy: cloudfront.CachePolicy.CACHING_OPTIMIZED,
        responseHeadersPolicy: headers,
        compress: true,
      },
      additionalBehaviors: {
        'api/history/*': apiBehavior(Duration.minutes(5), 'History'),
        // POST, never cached: the slow-storage button.
        'api/demo/*': {
          origin: apiOrigin,
          viewerProtocolPolicy: cloudfront.ViewerProtocolPolicy.REDIRECT_TO_HTTPS,
          allowedMethods: cloudfront.AllowedMethods.ALLOW_ALL,
          cachePolicy: cloudfront.CachePolicy.CACHING_DISABLED,
          originRequestPolicy: cloudfront.OriginRequestPolicy.ALL_VIEWER_EXCEPT_HOST_HEADER,
          responseHeadersPolicy: headers,
        },
        'api/*': apiBehavior(Duration.seconds(1), 'Live'),
      },
    });

    new s3deploy.BucketDeployment(this, 'DeploySite', {
      sources: [s3deploy.Source.asset(props.siteDir)],
      destinationBucket: siteBucket,
      distribution: this.distribution,
      distributionPaths: ['/index.html'], // assets have content hashes in their names
      prune: true,
    });

    // ---------- Reviewed cdk-nag findings ----------
    Validations.of(this.distribution).acknowledge(
      { id: 'AwsSolutions-CFR1', reason: 'Public demo site; no geo restriction needed.' },
      { id: 'AwsSolutions-CFR2', reason: 'WAF costs ~$5+/month; API Gateway throttling and CloudFront caching bound abuse for this demo.' },
      { id: 'AwsSolutions-CFR3', reason: 'Access logs add cost; API Gateway access logs cover the API.' },
      { id: 'AwsSolutions-CFR4', reason: 'Default *.cloudfront.net certificate (no custom domain), so the TLS policy cannot be raised.' },
    );
    Validations.of(siteBucket).acknowledge({
      id: 'AwsSolutions-S1',
      reason: 'Holds only public build output served through CloudFront; access logging adds cost.',
    });
    Validations.of(historyRole).acknowledge({
      id: 'AwsSolutions-IAM5',
      reason:
        'Scoped wildcards only: log streams of its own log group, tables of the telemetry database, ' +
        'and objects under vehicles/ in the lake (one object per Parquet file).',
    });
    // Helper Lambdas generated by CDK itself (site upload, bucket cleanup): code and policies are
    // managed by CDK, scoped to the asset and site buckets.
    for (const child of Stack.of(this).node.children) {
      const cid = child.node.id;
      if (cid.startsWith('Custom::CDKBucketDeployment') || cid.startsWith('Custom::S3AutoDeleteObjects')) {
        Validations.of(child).acknowledge(
          { id: 'AwsSolutions-IAM4', reason: 'CDK-managed helper Lambda uses AWSLambdaBasicExecutionRole for its logs.' },
          { id: 'AwsSolutions-IAM5', reason: 'CDK-managed helper: wildcards limited to the CDK asset bucket and the site bucket.' },
          { id: 'AwsSolutions-L1', reason: 'Runtime is chosen by CDK for its own helper Lambda and updated with aws-cdk-lib.' },
        );
      }
    }
    Validations.of(this.api).acknowledge({
      id: 'AwsSolutions-APIG4',
      reason: 'Read-only public demo data (simulated vehicles); throttled at the stage.',
    });
  }
}
