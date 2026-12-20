import { Duration, RemovalPolicy, Stack, Validations } from 'aws-cdk-lib';
import * as s3 from 'aws-cdk-lib/aws-s3';
import { Construct } from 'constructs';

export interface LakeProps {
  /** Keep the bucket (and its data) when the stack is destroyed. */
  readonly retainData: boolean;
}

/** The S3 data lake the sink writes to. Mirrors the bucket configured by hand in Phase B. */
export class Lake extends Construct {
  public readonly bucket: s3.Bucket;

  constructor(scope: Construct, id: string, props: LakeProps) {
    super(scope, id);
    const account = Stack.of(this).account;

    this.bucket = new s3.Bucket(this, 'Bucket', {
      // A fixed, readable name: the Glue tables, the sink's OUTPUT_URL and the docs refer to it.
      bucketName: `rust-telemetry-lake-${account}`,
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      objectOwnership: s3.ObjectOwnership.BUCKET_OWNER_ENFORCED,
      encryption: s3.BucketEncryption.S3_MANAGED,
      enforceSSL: true, // bucket policy: deny any request without TLS
      minimumTLSVersion: 1.2, // bucket policy: deny TLS < 1.2
      versioned: true, // protects against bugs/accidental deletes; old versions expire below
      transitionDefaultMinimumObjectSize: s3.TransitionDefaultMinimumObjectSize.ALL_STORAGE_CLASSES_128_K,
      lifecycleRules: [
        { id: 'errors-expire-30d', prefix: 'errors/', expiration: Duration.days(30) },
        { id: 'replays-expire-14d', prefix: 'replays/', expiration: Duration.days(14) },
        {
          id: 'vehicles-archive-90d',
          prefix: 'vehicles/',
          transitions: [{ storageClass: s3.StorageClass.GLACIER_INSTANT_RETRIEVAL, transitionAfter: Duration.days(90) }],
        },
        {
          id: 'housekeeping',
          noncurrentVersionExpiration: Duration.days(7),
          expiredObjectDeleteMarker: true,
          abortIncompleteMultipartUploadAfter: Duration.days(1),
        },
      ],
      removalPolicy: props.retainData ? RemovalPolicy.RETAIN : RemovalPolicy.DESTROY,
      // Only when data is NOT retained: empty the bucket (all versions) so destroy can delete it.
      autoDeleteObjects: !props.retainData,
    });

    Validations.of(this.bucket).acknowledge({
      id: 'AwsSolutions-S1',
      reason:
        'Server access logs would need a second bucket and add cost; write access is limited to one ' +
        'role and can be audited with CloudTrail S3 data events if required.',
    });
  }
}
